package shaif.jobs;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.joda.JodaModule;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.datatype.jsr310.deser.LocalDateTimeDeserializer;
import lombok.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.BeanNameAware;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Lazy;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.dao.support.DataAccessUtils;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.ParserContext;
import org.springframework.expression.common.TemplateParserContext;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.jdbc.core.*;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.interceptor.DefaultTransactionAttribute;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.DigestUtils;

import javax.annotation.PostConstruct;
import java.io.IOException;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/*

create schema tsy;
create table tsy.job(
 id bigint generated always as identity primary key,
 name text not null,
 parameters jsonb not null,
 context jsonb not null,
 is_done boolean not null default false,
 is_failed boolean not null default false,
 next_run_after timestamptz not null default now(),
 status_message text,
 parent_job_id bigint,
 return_value jsonb
);
create table tsy.job_depends_on(
 job_id bigint not null references tsy.job(id) on delete cascade,
 depends_on_job_id bigint not null check(depends_on_job_id<>job_id) on delete cascade,
 return_value jsonb
);
create unique index on tsy.job((md5(name||parameters::text)));

insert into tsy.job(name, parameters,context)values('pollerJob','{"repeatCount":4}'::jsonb,'{}'::jsonb) returning id;
insert into tsy.job(name, parameters,context)values('pollerJob','{"repeatCount":4}'::jsonb,'{}'::jsonb);
insert into tsy.job_depends_on(job_id, depends_on_job_id) values(106,107);

with recursive tq as(
select 1 as level, to_char(id, '000000000') as path, * from tsy.job where parent_job_id is null
union all
select tq.level+1, tq.path||to_char(job.id, '000000000'), job.* from tsy.job, tq where job.parent_job_id=tq.id)
select id,
  repeat(' ',level) || name as name,
  case when is_done then 'DONE'
       when is_failed then 'FAILED'
       when next_run_after>now() then 'WAIT ' ||(next_run_after-now())
       else 'ACTIVE'
  end || coalesce((select ', depends on ' ||string_agg('#'||j.id,'') from tsy.job_depends_on jdo, tsy.job j where jdo.job_id=tq.id and jdo.depends_on_job_id=j.id and not j.is_done),'')
  as job_state,
  status_message
from tq order by path

*/

/**
 * Сервис для выполнения связанных заданий.
 * Идея простая:
 * <ul>
 *  <li>Для каждой строки в спецтаблице в беспокнечном цикле вызывается метод execute бина, чье имя указано в таблице name</li>
 *  <li>У этого задания есть параметры и контекст выполнения, который можно изменять в методе execute</li>
 *  <li>Выполнение останавливается тогда, когда метод вернет специальное значени</li>
 *  </ul>
 *
 *  Каждый вызов execute происходит в транзакции.
 *
 *  Таким образом получаются следующие сущности
 *  <ul>
 *  <li>Метод объекта, взаимодействующий с БД и использующий соответствующие бины {@link JobExecutor}</li>
 *  <li>Бин, обрабатывающий задания {@link JobHandler}</li>
 *  <li>Выполняющееся задание {@link Job}</li>
 *  <li>Ссылка на выполняющееся задание {@link JobExecution}</li>
 *  <ul><li>Состояние выполняющегося задания {@link JobState}</li></ul>
 *  <li>Параметры выполняющегося задания - некоторый класс</li>
 *  <li>Контекст выполняющегося задания - некоторый класс, который сериализуеся после очередного вызова execute и дресериализуется перед вызовом.
 *  Он позволяет сохранять состояния между вызовами</li>
 *  <li>Результат работы задания - например, задание может опращивать несколько сторонних веб-сервисов и собирать их ответы
 *  в единый результат, который и возвращает</li>
 *  </ul>
 *
 *  Метод может возвращать значения
 *  <ul>
 *      <li><code>ABORT</code> - остановка выполнения задания, больше execute вызываться не будет. Транзакция откатывается</li>
 *      <li><code>STOP</code> - то же самое, что и <code>ABORT</code>, но при этом сохраняется контекст. Транзакция откатывается</li>
 *      <li><code>DONE</code> - окончание выполнения задания</li>
 *      <li><code>CONTINUE</code> - продолжение выполнения задания</li>*
 *  </ul>
 *
 *  Для каждого состояния необходимо указывать текствов сообщение, описывающее состояние задания.
 *
 *  Для <code>DONE</code> можно указывать возвращаемое значение. Для <code>CONTINUE</code> - время ожидания перед следующим выполнением.
 *
 *  Параметры, контекст и возвращаемое значение сериализуются/десереиализуются с помощью Jackson.
 *
 *  Задания могут зависеть друг от друга - если задание А зависит от задания Б, то выполнение задания А начнется
 *  только после окончания задания Б.
 *
 *  Задание может вернуть значение. Это значение можно получить в других заданиях.
 *
 * Задания берутся из таблицы job, которые not is_done & not is_failed, и которые не ожидают окончания других заданий.
 * name - это имя сприрговского бина, который обрабатывает задание и должен реализовывать интерфейс JobHandler.
 * Этот сервис работает только под Spring.
 * Каждый класс, соответствуюзщий заданию, должен иметь вид:
 * <pre>
 * @ Service // для Спринга
 * @ Slf4j // log точно будет нужен
 * @ Data // для реализации BeanNameAware
 * public class PollerJob implements JobHandler {
 *      String beanName; // для реализации BeanNameAware
 *
 *     public JobResult execute(Job job) {
 *         MyJobParameters params = job.getParameters(MyJobParameters.class);
 *         log.info("Count:{}/jobId:"+job.getId(), params.getRepeatCount());
 *
 *         MyJobContext ctx = job.getContext(MyJobContext.class);
 *         ... что-то делаем ...
 *         ctx.setProperty(valueOfProperty);
 *         if(...) return JobResult.CONTINUE("Continue working");
 *         return JobResult.DONE(new MyJobReturnValue(....), "Message");
 * </pre>
 */

@Slf4j
@Service
@Data
public class JobExecutor implements BeanNameAware {
    @Autowired
    @ToString.Exclude
    JdbcTemplate jt;

    @Autowired
    @Lazy
    @ToString.Exclude
    ApplicationContext applicationContext;

    @ToString.Exclude
    TransactionTemplate transactionTemplate;

    @Autowired
    @Lazy
    @ToString.Exclude
    PlatformTransactionManager transactionManager;

    private JobExecutor self;
    public JobExecutor getSelf(){
        if(self!=null) return self;
        synchronized (this) {
            self = applicationContext.getBean(getBeanName(), JobExecutor.class);
        }
        return self;
    };

    @Value("${job-executor.schema-name:tsy}")
    String schemaName;

    @Value("${job-executor.job-name-filter:true}")
    String jobNameFilter="true";

    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    @ToString.Exclude
    private ExpressionParser spelExpressionParser = new SpelExpressionParser();

    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    @ToString.Exclude
    private ParserContext parserContext = new TemplateParserContext();
    private String beanName;

    public String expandSpelExpression(String querySource) {
        var rv= spelExpressionParser.parseExpression(querySource, parserContext).getValue(this, String.class);
        return rv;
    }

    @Value("${job-executor.threads:10}")
    int threadsCount;

    @ToString.Exclude
    ExecutorService executorService;

    @ToString.Exclude
    Semaphore workerSemaphore;

    @ToString.Exclude
    private volatile int semaphorePermitsCount = 0;

    private final String selectRowToProcessQryMain="select * " +
            " from #{schemaName}.job where not job.is_done and not job.is_failed " +
            " and not exists(select * from #{schemaName}.job_depends_on jdo, #{schemaName}.job j2 where job.id=jdo.job_id and jdo.depends_on_job_id=j2.id and not(j2.is_done or #{failedJobHandlerBeanNamesClause}))" +
            " and job.next_run_after<=now()" +
            " and #{jobNameFilter}" +
            " and case when cardinality(job.awaited_locks)>0 then not exists(select * from #{schemaName}.job_locks l join #{schemaName}.job j1 on l.job_id=j1.id where not j1.is_done and not j1.is_failed and l.ref=any(job.awaited_locks) and job.id<>j1.id) else true end " +
            " and job.name<>all(?)";

    private String selectRowToProcessQry = selectRowToProcessQryMain +
            " order by next_run_after"+
            " for update of job skip locked" +
            " limit 1";

    private String selectRowToRecheckQry = "select exists("+selectRowToProcessQryMain+" and job.id=?)";

    @ToString.Exclude
    private String updateOnAbortQry = "update #{schemaName}.job set status_message=?, is_failed=true where id=?";
    @ToString.Exclude
    private String updateOnDoneQry = "update #{schemaName}.job set status_message=?, context=?::jsonb, is_done=true, return_value=?::jsonb where id=?";
    @ToString.Exclude
    private String updateOnStopQry = "update #{schemaName}.job set status_message=?, context=?::jsonb, next_run_after='4000-01-01 00:00:00' where id=?";
    @ToString.Exclude
    private String updateOnContinueQry = "update #{schemaName}.job set status_message=?, context=?::jsonb, next_run_after=coalesce(to_timestamp(?),next_run_after), return_value=coalesce(?::jsonb, return_value) where id=?";
    @ToString.Exclude
    private String updateOnExceptionQry = "update #{schemaName}.job set status_message=?, is_failed=true where id=?";
    @ToString.Exclude
    private String insertOnSubmitQry = "insert into #{schemaName}.job(name, parameters,context,is_done,is_failed, next_run_after, status_message, parent_job_id)" +
            "values(?,?::jsonb,jsonb_build_object(),false,false,to_timestamp(?),'started',?) " +
            "on conflict(md5(name||parameters::text)) do update set next_run_after=least(job.next_run_after, excluded.next_run_after) " +
            "returning id";
    @ToString.Exclude
    private String getExistingJobIdQry ="select id from #{schemaName}.job where md5(name || parameters::text)=md5(?||?::jsonb::text)";
    @ToString.Exclude
    private String insertDependsOnQry = "insert into #{schemaName}.job_depends_on(job_id,depends_on_job_id) select ?, j.id from #{schemaName}.job j where j.id=?";
    @ToString.Exclude
    private String insertDependentOfQry = "insert into #{schemaName}.job_depends_on(job_id,depends_on_job_id) select j.id,? from #{schemaName}.job j where j.id=?";
    @ToString.Exclude
    private String getJobStateQry = "select *, is_done as done, is_failed as failed from #{schemaName}.job where id=?";
    @ToString.Exclude
    protected String clearJobDependsOnQry = "delete from #{schemaName}.job_depends_on jdo\n" +
            " where not exists(select * from #{schemaName}.job j where jdo.job_id=j.id and (not j.is_done or j.is_failed))\n" +
            "  and not exists(select * from #{schemaName}.job j where jdo.depends_on_job_id=j.id and (not j.is_done or j.is_failed))";
    @ToString.Exclude
    protected String clearJobQry = "delete from #{schemaName}.job j\n" +
            " where not exists(select * from #{schemaName}.job_depends_on jdo where j.id=jdo.job_id)\n" +
            "   and not exists(select * from #{schemaName}.job_depends_on jdo where j.id=jdo.depends_on_job_id)" +
            " and (j.is_done and not j.is_failed) and j.next_run_after<now()-make_interval(mins:=120)";

    @ToString.Exclude
    protected String lockKeyQry="with sl as("+
            " select true cnt from #{schemaName}.job_locks where ref=? for update skip locked"+
            ")," +
            "tl as(select * from #{schemaName}.job_locks where ref=?)"+
            " insert into tsy.job_locks as jl(ref, job_id, last_locked_at)values(?, ?, clock_timestamp()::timestamp)"+
            "  on conflict(ref) do update set job_id=excluded.job_id, last_locked_at=case when jl.job_id=excluded.job_id then jl.last_locked_at else excluded.last_locked_at end"+
            "  where not exists(select * from tsy.job j where not j.is_done and not j.is_failed and j.id=jl.job_id and j.id<>abs(excluded.job_id))" +
            " and (not exists(select * from tl) or exists(select * from sl))";

    protected String getContextQry = "select context::text from #{schemaName}.job where id=?";
    protected String setContextQry = "update #{schemaName}.job set context=?::jsonb where id=?";

    protected String getParametersQry = "select parameters::text from #{schemaName}.job where id=?";
    protected String setParametersQry = "update #{schemaName}.job set parameters=?::jsonb where id=?";

    @ToString.Exclude
    protected String addLockKeyQry ="update #{schemaName}.job set awaited_locks=array(select ? union select v from unnest(coalesce(awaited_locks,array[]::text[])) as u(v)) where id=?";

    @ToString.Exclude
    protected String removeLockKeyInJobQry ="update #{schemaName}.job set awaited_locks=array(select v from unnest(coalesce(awaited_locks,array[]::text[])) as u(v) except select ?) where id=?";


    @ToString.Exclude
    final ObjectMapper om = new ObjectMapper();
    {
        om.registerModule(new JavaTimeModule());
        JavaTimeModule javaTimeModule = new JavaTimeModule();
        javaTimeModule.addDeserializer(LocalDateTime.class, new LocalDateTimeDeserializer(DateTimeFormatter.ofPattern("yyyy-MM-dd H:m:s")));
        javaTimeModule.addDeserializer(LocalDateTime.class, new LocalDateTimeDeserializer(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'H:m:s.SSS")));
        om.disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);
        JodaModule jodaModule = new JodaModule();
        om.registerModule(javaTimeModule);
        om.registerModule(jodaModule);
    }
    public ObjectMapper getObjectMapper(){
        return om;
    }

    private <T> T sync(Object lock, Supplier<T> supplier){
        synchronized (lock) {
            return supplier.get();
        }
    }
    List<String> failedJobHandlerBeanNames;
    String failedJobHandlerBeanNamesClause = "false";

    private void createTables(){
        if(jt.queryForObject(expandSpelExpression("select 2=(\n" +
                "  select count(*) from information_schema.tables t where t.table_schema='#{schemaName}'\n" +
                "  and table_name in('job','job_depends_on')\n" +
                ")"),Boolean.class)){
            log.info(String.format("Required tables were found in %s schema", getSchemaName()));
            return;
        }
        String createTablesScript = "create table #{schemaName}.job(\n" +
                " id bigint generated always as identity primary key,\n" +
                " name text not null,\n" +
                " parameters jsonb not null,\n" +
                " context jsonb not null,\n" +
                " is_done boolean not null default false,\n" +
                " is_failed boolean not null default false,\n" +
                " next_run_after timestamptz not null default now(),\n" +
                " status_message text,\n" +
                " parent_job_id bigint,\n" +
                " return_value jsonb," +
                " awaited_locks text[]\n" +
                ");\n" +
                "create table #{schemaName}.job_depends_on(\n" +
                " job_id bigint not null,\n" +
                " depends_on_job_id bigint not null check(depends_on_job_id<>job_id)," +
                "primary key(job_id, depends_on_job_id),\n" +
                "unique(depends_on_job_id, job_id),\n" +
                " return_value jsonb\n" +
                ");\n" +
                "create unique index on #{schemaName}.job((md5(name||parameters::text)));\n" +
                "create table #{schemaName}.job_locks (\n" +
                "  ref text NOT NULL,\n" +
                "  job_id int8 NULL,\n" +
                "  last_locked_at timestamp NULL,\n" +
                "  CONSTRAINT job_locks_pkey PRIMARY KEY (ref)\n" +
                ");";
        jt.execute(expandSpelExpression(createTablesScript));
    }

    @PostConstruct
    public void init(){
        transactionTemplate = new TransactionTemplate(transactionManager);
        if(applicationContext==null){
            throw new RuntimeException("ApplicationContext is not set");
        }
        failedJobHandlerBeanNames = List.of(applicationContext.getBeanNamesForType(FailedJobHandler.class));
        if(failedJobHandlerBeanNamesClause==null || failedJobHandlerBeanNames.isEmpty()){
            failedJobHandlerBeanNamesClause = "false";
        }else{
            String quote = "$_" + DigestUtils.md5DigestAsHex(UUID.randomUUID().toString().getBytes()) + "$";
            failedJobHandlerBeanNamesClause = "(not job.is_failed or job.name in(" + failedJobHandlerBeanNames.stream().map(s -> quote + s + quote).collect(Collectors.joining(","))+"))";
        }

        createTables();
        log.info("Starting with worker number={}", threadsCount);
        selectRowToProcessQry = expandSpelExpression(selectRowToProcessQry);
        selectRowToRecheckQry = expandSpelExpression(selectRowToRecheckQry);
        updateOnAbortQry = expandSpelExpression(updateOnAbortQry);
        updateOnDoneQry = expandSpelExpression(updateOnDoneQry);
        updateOnStopQry = expandSpelExpression(updateOnStopQry);
        updateOnContinueQry = expandSpelExpression(updateOnContinueQry);
        updateOnExceptionQry = expandSpelExpression(updateOnExceptionQry);
        insertOnSubmitQry = expandSpelExpression(insertOnSubmitQry);
        getExistingJobIdQry = expandSpelExpression(getExistingJobIdQry);
        insertDependsOnQry = expandSpelExpression(insertDependsOnQry);
        insertDependentOfQry = expandSpelExpression(insertDependentOfQry);
        getJobStateQry = expandSpelExpression(getJobStateQry);
        clearJobDependsOnQry = expandSpelExpression(clearJobDependsOnQry);
        clearJobQry = expandSpelExpression(clearJobQry);
        lockKeyQry = expandSpelExpression(lockKeyQry);
        addLockKeyQry = expandSpelExpression(addLockKeyQry);
        removeLockKeyInJobQry = expandSpelExpression(removeLockKeyInJobQry);
        setContextQry = expandSpelExpression(setContextQry);
        getContextQry = expandSpelExpression(getContextQry);
        getParametersQry = expandSpelExpression(getParametersQry);
        setParametersQry = expandSpelExpression(setParametersQry);

        if(threadsCount==0){
            throw new RuntimeException("threadCount is not set");
        }
        executorService = Executors.newFixedThreadPool(threadsCount);

        workerSemaphore = new Semaphore(1);
        this.semaphorePermitsCount = 1;

        submit("databaseCleanerJob", "{}", Instant.now(), null, List.of(), List.of(), true);

        for (int i = 0; i < threadsCount; i++) {
            try {
                executorService.submit(this::doWork);
            }catch (Throwable ex){
                log.error("Exception:{}", ex.getMessage(), ex);
            }
        }

    }

    private void submitBackgroudJob(BackgroundJobHandler jobHandler) {
        var newJobParameters = new BackgroundJobHandler.Parameters();
        newJobParameters.setJobExecutorName("jobExecutor");
        submit(jobHandler.getBeanName(),
                newJobParameters,
                Instant.now(),
                null,
                List.of(),
                List.of(),
                true);
    }

    private final BeanPropertyRowMapper<Job> jobBeanPropertyRowMapper = new BeanPropertyRowMapper<>(Job.class);
    private final DefaultTransactionAttribute transactionAttribute = new DefaultTransactionAttribute();
    private volatile boolean stopProcessing = false;
    private volatile boolean restart = false;

    @SneakyThrows
    public void shutdown(){
        stopProcessing = true;
        executorService.shutdown();
        executorService.awaitTermination(10, TimeUnit.SECONDS);
    }

    final private ConcurrentHashMap<String, Integer> runningBeans = new ConcurrentHashMap<>();
    final private ConcurrentHashMap<String, Integer> runningBeanLimits = new ConcurrentHashMap<>();
    final private String[] emptyStringArray = new String[]{};

    private void doWork() {
        try {
            while (true) {
                if(stopProcessing){
                    return;
                }

                List<Job> jobToRun = null;
                TransactionStatus ts=null;
                Job jr=null;
                JobHandler executionBean=null;
                workerSemaphore.acquireUninterruptibly();
                Array toFilterOutParameter=null;
                try {
                    var toFilterOut = sync(runningBeans, () -> runningBeanLimits.entrySet().stream().filter(e -> coalesce(runningBeans.get(e.getKey()),0) >= e.getValue()).map(v -> v.getKey()).collect(Collectors.toList()));
                    toFilterOutParameter = jt.execute((Connection cn) -> cn.createArrayOf(JDBCType.VARCHAR.getName(), toFilterOut.toArray(emptyStringArray)));

                    log.debug("To filter out:{}", toFilterOut);
                    log.debug("Current semaphore permits before aquire:{}, permits in semaphore:{}", semaphorePermitsCount, workerSemaphore.availablePermits());

                    ts = transactionManager.getTransaction(transactionAttribute);
                    jobToRun = jt.query(selectRowToProcessQry, jobBeanPropertyRowMapper, toFilterOutParameter);
                    log.debug("Job to run:{}", jobToRun.isEmpty() ? "NOTHING" : jobToRun.get(0).getName());
                    if (!jobToRun.isEmpty()) {
                        jr = jobToRun.get(0);
                        //jt.execute("set enable_seqscan to false");
                        if(jt.queryForObject(selectRowToRecheckQry, Boolean.class, toFilterOutParameter, jr.getId())) {
                            executionBean = applicationContext.getBean(jr.getName(), JobHandler.class);
                            runningBeans.compute(jr.getName(), (k, v) -> v == null ? 1 : v + 1);
                            var limit = executionBean.getMaxRunningLimit();
                            runningBeanLimits.compute(jr.getName(), (k, v) -> limit);
                        }else {
                            jobToRun=null;
                            jr=null;
                        }
                    }
                } catch (Exception ex) {
                    log.error("Exception:{}", ex.getMessage(), ex);
                }finally {
                    jt.execute("set enable_seqscan to true");
                    if(toFilterOutParameter!=null) toFilterOutParameter.free();
                    // adaptive semaphore permits runtime tuning:
                    // when we have nothing to do, we'll decrease available permits till one
                    // when we have jobs to process we'll increase available permits by one until min(threadsCount, 32).
                    // we do it before the job execution because it may take long time and we want allow work for another
                    // workers during the execution
                    if (jobToRun == null || jobToRun.isEmpty()) synchronized (workerSemaphore){ //jobToRun==null - у нас стряслась какая-то беда и до jt.query дело не дошло
                        if (semaphorePermitsCount > 1) {
                            semaphorePermitsCount--;
                        }else{
                            workerSemaphore.release();
                        }
                    } else synchronized (workerSemaphore) {
                        if (semaphorePermitsCount < Math.min(threadsCount, 32)) {
                            semaphorePermitsCount++;
                            workerSemaphore.release(2);
                        }else{
                            workerSemaphore.release();
                        }
                    }
                    log.debug("Current semaphore permits:{}", semaphorePermitsCount);
                }
                log.debug("Running beans:{} Running beans limit:{}", runningBeans, runningBeanLimits);

                if(jr!=null) {
                    Object svp = ts.createSavepoint();
                    jr.setJobExecutor(this.getSelf());
                    try {
                        JobState result = executionBean.execute(jr);

                        if (result == null) {
                            result = JobState.DONE("Done");
                        }
                        if (result.getStatus() == JobState.Status.ABORT) {
                            ts.rollbackToSavepoint(svp);
                            log.error("ABORT job {}/{}:{}", jr.getName(), jr.getId(), result.getMessage());

                            jt.update(updateOnAbortQry, result.getMessage(), jr.getId());
                        } else if (result.getStatus() == JobState.Status.DONE) {
                            ts.releaseSavepoint(svp);
                            log.info("DONE job {}/{}:{}", jr.getName(), jr.getId(), result.getMessage());

                            jt.update(updateOnDoneQry,
                                    result.getMessage(),
                                    jr.getContext(),
                                    result.getReturnValue() != null ? om.writeValueAsString(result.getReturnValue()) : null,
                                    jr.getId());
                            if (executionBean instanceof BackgroundJobHandler) {
                                this.submitBackgroudJob((BackgroundJobHandler) executionBean);
                            }
                        } else if (result.getStatus() == JobState.Status.STOP) {
                            ts.releaseSavepoint(svp);
                            log.info("STOP job {}/{}:{}", jr.getName(), jr.getId(), result.getMessage());
                            jt.update(updateOnStopQry, result.getMessage(), jr.getContext(), jr.getId());
                        } else if (result.getStatus() == JobState.Status.CONTINUE) {
                            ts.releaseSavepoint(svp);
                            log.debug("CONTINUE job {}/{}, next run at {}:{}", jr.getName(), jr.getId(), result.getNextRun(), result.getMessage());
                            jt.update(updateOnContinueQry, result.getMessage(), jr.getContext(), result.getNextRun().toEpochMilli() / 1000.0, result.getReturnValue(), jr.getId());
                        }
                    } catch (Throwable ex) {
                        log.error("EXCEPTION in job {}/{}:{}", jr.getName(), jr.getId(), ex.getMessage(), ex);
                        ts.rollbackToSavepoint(svp);
                        log.warn("Rollback to savepoint");
                        jt.update(updateOnExceptionQry, ex.getMessage(), jr.getId());
                    } finally {
                        transactionManager.commit(ts);
                        log.debug("TX commited");
                        runningBeans.compute(jr.getName(), (k, v) -> v == null ? 0 : v - 1);
                    }
                }else {
                    if (ts == null) {
                        log.error("Transaction is null");
                        throw new RuntimeException("Transaction is null");
                    }
                    transactionManager.commit(ts);
                    log.debug("Nothing found, TX commited");
                    //кто первый встал - того и тапки
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException e) {
                        stopProcessing=true;
                        throw new RuntimeException(e);
                    }
                }
            }
        } catch (Exception e) {
            log.error("Got transaction exception:", e);
        }
    }

    public static <T> T coalesce(T ...items) {
        for(T i : items) if(i != null) return i;
        return null;
    }

    /**
     * Постановка задания в очередь на выполнение. Так как это происходит в рамках транзакции, добавляемое задание
     * становится видимым для остальных только по окончанию транзакции, т.е. при вызове в execute - только по окончанию
     * этого метода
     * @param beanName имя бина, реализующего задание
     * @param parameters ссылка на объект с параметрами задания. Он будет сериализован в JSON
     * @param runAfter время, после которого задание должно выполниться
     * @param parentJobId id родительского задания, используется для отображения иерархии заданий для просомтра состояния всех заданий
     * @param dependsOn список id заданий, окончания выполнения которых будет ожидать отправляемое задание
     * @param dependentOf список id заданий, которые будут дожидаться окончания выполнения отправляемого задания
     * @param ignoreExistingJob игнорировать ли уже существующее задание с таким же именем и параметрами
     * @return id добавленного или уже существующего задания
     */
    public Long submit(@NonNull String beanName,
                       @NonNull Object parameters,
                       @NonNull Instant runAfter,
                       Long parentJobId,
                       @NonNull List<Long> dependsOn,
                       @NonNull List<Long> dependentOf,
                       boolean ignoreExistingJob)
    {
        AtomicReference<String> toInsertRef = new AtomicReference<>();
        while(true) {
            var rv = transactionTemplate.execute(ts -> {
                Long iid = null;
                try {
                    String toInsert = parameters instanceof String ? (String) parameters : om.writeValueAsString(parameters);
                    toInsertRef.set(toInsert);

                    var iids = jt.queryForList(insertOnSubmitQry, Long.class,
                            beanName, toInsert, runAfter.toEpochMilli() / 1000.0, parentJobId);
                    if (!iids.isEmpty()) {
                        iid = iids.get(0);
                    } else {
                        toInsertRef.set(toInsert);
                    }
                } catch (JsonProcessingException ex) {
                    throw new CannotAddRowToJobTableException(String.format("Cannot add row to job table:%s", ex.getMessage()), ex);
                }

                if (iid != null) {
                    for (Long jid : dependsOn) {
                        jt.update(insertDependsOnQry, iid, jid);
                    }
                    for (Long jid : dependentOf) {
                        jt.update(insertDependentOfQry, iid, jid);
                    }
                } else {
                    if (ignoreExistingJob) {
                        log.warn("Submitted job {} already exists in job table", beanName);
                        iid = 0L;
                        var iids = jt.queryForList(getExistingJobIdQry, Long.class, beanName, toInsertRef.get());
                        if (!iids.isEmpty()) iid = iids.get(0);
                    } else {
                        throw new JobAlreadyExistsException(String.format("Job with name %s and specified parameters already exist", beanName));
                    }
                }
                return iid;
            });
            if(rv==null || rv>0) return rv;
        }
    }

    public Long submit(@NonNull JobHandler bean,
                       @NonNull Object parameters,
                       @NonNull Instant runAfter,
                       Long parentJobId,
                       @NonNull List<Long> dependsOn,
                       @NonNull List<Long> dependentOf,
                       boolean ignoreExistingJob){
        return submit(bean.getBeanName(), parameters,runAfter, parentJobId, dependsOn, dependentOf, ignoreExistingJob);
    }
    public Long submit(@NonNull JobHandler bean,
                       @NonNull Object parameters){
        return submit(bean.getBeanName(), parameters,Instant.now(), null, List.of(), List.of(), true);
    }
    public Long submit(@NonNull JobHandler bean,
                       @NonNull Object parameters,
                       Long parentJobId
                       ){
        return submit(bean.getBeanName(), parameters,Instant.now(), parentJobId, List.of(), List.of(), true);
    }
    public Long submit(@NonNull JobHandler bean,
                       @NonNull Object parameters,
                       @NonNull List<Long> dependsOn
                       ){
        return submit(bean.getBeanName(), parameters,Instant.now(), null, dependsOn, List.of(), true);
    }
    public Long submit(@NonNull JobHandler bean,
                       @NonNull Object parameters,
                       Long parentJobId,
                       @NonNull List<Long> dependsOn
    ){
        return submit(bean.getBeanName(), parameters,Instant.now(), parentJobId, dependsOn, List.of(), true);
    }

    /**
     *
     * @param bean бин типа GenericJobHandler
     * @param parameters параметры
     * @param runAfter время старта
     * @param parentJobId родительский jobId
     * @param dependsOn от кого зависит
     * @param dependentOf кто от него зависит
     * @param ignoreExistingJob игнорировать ли имеющийся запуск или выбрасывать ошибку
     * @return
     * @param <P> параметры
     * @param <C> контекст
     * @param <T> собственно тип обработчика
     */
    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull T bean,
                                                               @NonNull P parameters,
                                                               @NonNull Instant runAfter,
                                                               Long parentJobId,
                                                               @NonNull List<Long> dependsOn,
                                                               @NonNull List<Long> dependentOf,
                                                               boolean ignoreExistingJob
    ){
        return submit(bean, parameters, runAfter, parentJobId, dependsOn, dependentOf, ignoreExistingJob);
    }

    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull T bean,
                                                              @NonNull P parameters)
    {
        return submit(bean, parameters);
    }

    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull T bean,
                                                              @NonNull P parameters,
                                                              @NonNull List<Long> dependsOn
    ){
        return submit(bean, parameters, dependsOn);
    }
    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull T bean,
                                                              @NonNull P parameters,
                                                              Long parentJobId,
                                                              @NonNull List<Long> dependsOn
    ){
        return submit(bean, parameters, parentJobId, dependsOn);
    }



    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull Class<T> beanClass,
                       @NonNull P parameters,
                       @NonNull Instant runAfter,
                       Long parentJobId,
                       @NonNull List<Long> dependsOn,
                       @NonNull List<Long> dependentOf,
                       boolean ignoreExistingJob
                       ){
        return submit(applicationContext.getBean(beanClass), parameters, runAfter, parentJobId, dependsOn, dependentOf, ignoreExistingJob);
    }

    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull Class<T> beanClass,
                                                               @NonNull P parameters)
    {
        return submit(applicationContext.getBean(beanClass), parameters);
    }

    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull Class<T> beanClass,
                                                               @NonNull P parameters,
                                                               @NonNull List<Long> dependsOn
    ){
        return submit(applicationContext.getBean(beanClass), parameters, dependsOn);
    }
    public<P, C, T extends GenericJobHandler<P,C>> Long start(@NonNull Class<T> beanClass,
                                                               @NonNull P parameters,
                                                               Long parentJobId,
                                                               @NonNull List<Long> dependsOn
    ){
        return submit(applicationContext.getBean(beanClass), parameters, parentJobId, dependsOn);
    }

    /**
         * Получение возвращаемого значения задания
         * @param jobId id задания
         * @param clazz класс, который необходимо десериализовать из JSON
         * @param <T> тип, который необходимо десериализовать из JSON
         * @return обернутый в Optional результат выполнения задания
         * @throws CannotDeserializeReturnValueException если не удалась десериализация
         * @throws NoJobFoundException не удалось найти задние с соответствующим id
         */
    public<T> Optional<T> getOptionalReturnValue(Long jobId, Class<T> clazz){
        try {
            String qry = expandSpelExpression("select return_value::text from #{schemaName}.job where job.id=?");
            log.debug("return value query:{}, jobId={}", qry, jobId);
            final String content = jt.queryForObject(qry, String.class, jobId);
            if(content==null){
                return Optional.empty();
            }
            T v = om.readValue(content, clazz);
            return Optional.of(v);
        } catch (IOException e) {
            throw new CannotDeserializeReturnValueException(String.format("Cannot deserialize return value for passed class:%s", clazz.getCanonicalName()), e);
        } catch (EmptyResultDataAccessException ex){
            throw new NoJobFoundException("No job found for id=" + jobId, ex);
        }
    }

    /**
         * Получение возвращаемого значения задания
         * @param jobId id задания
         * @return обернутый в Optional результат выполнения задания
         * @throws CannotDeserializeReturnValueException если не удалась десериализация
         * @throws NoJobFoundException не удалось найти задние с соответствующим id
         */
    public Optional<String> getOptionalReturnValue(Long jobId){
        String qry = expandSpelExpression("select return_value::text from #{schemaName}.job where job.id=?");
        log.debug("return value query:{}, jobId={}", qry, jobId);
        final String content = jt.queryForObject(qry, String.class, jobId);
        return Optional.ofNullable(content);
    }

    public Optional<String> getOptionalReturnValue(JobExecution jobExecution) {
        return getOptionalReturnValue(jobExecution.getJobId());
    }

    public <T> Map<Long,T> getReturnValues(Iterable<Long> jobIds, Class<T> clazz) {
        String qry = expandSpelExpression("select job.id, return_value::text from #{schemaName}.job where job.id=any(?)");
        return jt.query(qry, (PreparedStatementSetter)  ps-> ps.setArray(1, jt.execute((Connection cn) -> cn.createArrayOf(JDBCType.BIGINT.getName(), StreamSupport.stream(jobIds.spliterator(), false).toArray()))),
          rs -> {
                        try {
                            var rv = new HashMap<Long,T>();
                            while(rs.next()) {
                                var json = rs.getString(2);
                                if(json!=null) {
                                    rv.put(rs.getLong(1), om.readValue(json, clazz));
                                }
                            }
                            return rv;
                        } catch (JsonProcessingException e) {
                            throw new RuntimeException(e);
                        }
                    }
        );
    }

    /**
     * Получение текущего состояния задания
     * @param jobId id задания
     * @return JobState, обернутый в Optional. Доступен только статус и сообщение.
     */
    Optional<JobState> getOptionalJobState(long jobId){
        List<Job> jobs = jt.query(getJobStateQry, jobBeanPropertyRowMapper, jobId);
        if(jobs.size()>1){
            throw new GetMoreThanOneRowFromJobTable("Get more than one row from job table when access by primary key");
        }
        if(jobs.isEmpty()){
            return Optional.empty();
        }
        Job job = jobs.get(0);

        if(job.isDone()){
            return Optional.of(JobState.DONE(job.getStatusMessage()));
        }else if(job.isFailed()){
            return Optional.of(JobState.ABORT(job.getStatusMessage()));
        }else if(job.getNextRunAfter().isAfter(Instant.now().plus(Duration.ofDays(365*100)))){
            return Optional.of(JobState.STOP(job.getStatusMessage()));
        }else{
            return Optional.of(JobState.CONTINUE(job.getStatusMessage()));
        }
    }

    /**
     * Добавляет пару зависимостей заданий
     * @param jobId задание, которое становится зависимым
     * @param dependsOnJobId задание, от которого оно будет зависеть
     */
    public void dependOn(long jobId, long dependsOnJobId){
        jt.update(expandSpelExpression("insert into #{schemaName}.job_depends_on(job_id,depends_on_job_id)values(?,?) on conflict do nothing"), jobId, dependsOnJobId);
    }

    public void independOn(long jobId, long dependsOnJobId){
        jt.update(expandSpelExpression("delete from #{schemaName}.job_depends_on jdo where (jdo.job_id,jdo.depends_on_job_id)=(?,?)"), jobId, dependsOnJobId);
    }

    public void independAll(long jobId){
        jt.update(expandSpelExpression("delete from #{schemaName}.job_depends_on jdo where jdo.depends_on_job_id=?"), jobId);
    }

    /**
     * Получение задания по его id
     * @param jobId id задания
     * @return задание
     */
    public Job getJobById(@NonNull Long jobId){
        Job job = DataAccessUtils.singleResult(jt.query(expandSpelExpression("select * from #{schemaName}.job where id=?"),
                (rs, rowNum) -> {
                    var rv = new Job();
                    rv.setFailed(rs.getBoolean("is_failed"));
                    rv.setDone(rs.getBoolean("is_done"));
                    rv.setContext(rs.getString("context"));
                    rv.setParameters(rs.getString("parameters"));
                    rv.setStatusMessage(rs.getString("status_message"));
                    rv.setId(rs.getLong("id"));
                    rv.setName(rs.getString("name"));
                    rv.setParentJobId(rs.getLong("parent_job_id"));
                    rv.setNextRunAfter(((Timestamp)rs.getObject("next_run_after")).toInstant());
                    return rv;
                }, jobId));
        if(null==job) return null;
        job.setJobExecutor(this.getSelf());
        return job;
    }

    public List<Long> getJobIdsByName(@NonNull String jobName){
        return jt.queryForList(expandSpelExpression("select j.id from #{schemaName}.job j where j.name=?"), Long.class, jobName);
    }

    /**
     * restart failed job
     * @return voi
     */
    public void restartJob(@NonNull Long jobId){
        jt.update(expandSpelExpression("update #{schemaName}.job set is_failed=false where id=?"),jobId);
    }

    /**
     * Run job now
     */
    public void runJob(@NonNull Long jobId){
        jt.update(expandSpelExpression("update #{schemaName}.job set next_run_after=now() where id=?"),jobId);
    }
    /**
     * Stop job by setting run time to infinity
     */
    public void stopJob(@NonNull Long jobId){
        jt.update(expandSpelExpression("update #{schemaName}.job set next_run_after='4000-01-01' where id=?"),jobId);
    }
    public void deleteJob(@NonNull Long jobId){
        jt.update(expandSpelExpression("delete from #{schemaName}.job where id=?"),jobId);
    }

    public void runAllJobs(JobHandler jh){
        for(var jid: getJobIdsByName(jh.getBeanName()))
            runJob(jid);
    }
    public void  stopAllJobs(JobHandler jh){
        for (var jid: getJobIdsByName(jh.getBeanName()))
            stopJob(jid);
    }

    public List<JobExecution> listDependentJobs(@NonNull Long jobId){
        return jt.queryForList(expandSpelExpression("select jdo.job_id from #{schemaName}.job_depends_on jdo where jdo.depends_on_job_id=?"),Long.class, jobId)
                .stream()
                .map(v-> getJobExecution(v))
                .collect(Collectors.toList());
    }

    public List<JobExecution> listDependsOnJobs(@NonNull Long jobId){
        return jt.queryForList(expandSpelExpression("select jdo.depends_on_job_id from #{schemaName}.job_depends_on jdo where jdo.job_id=?"),Long.class, jobId)
                .stream()
                .map(v-> getJobExecution(v))
                .collect(Collectors.toList());
    }

    public JobExecution getJobExecution(@NonNull Long jobId){
        return new JobExecution(jobId, this);
    }

    @Override
    public void setBeanName(String s) {
        this.beanName = s;
    }

    /**
     * Lock any string. Locks are just rows in job_locks table with job id of job owning the lock.
     * Lock is released when job calls unlockKey or becomes is_done or is_failed
     * @param lockKey key to lock
     * @param id id of job trying to lock
     * @return true if lock obtained false otherwise
     */
    public boolean lockKey(String lockKey, long id) {
        var rv = 1==jt.update(lockKeyQry, lockKey, lockKey, lockKey, id);
        removeLockKeyInJob(lockKey, id);
        return rv;
    }

    /** Add specified lock key to wait on - until the key is not unlocked, the job will not be selected for execution.
     * <b>It is very important to not call lockKey on each attempt, but wait on the lock key</b> - with big count of jobs doing so job owning the lock
     * could not get selected for execution and lock will never release.
     * Typical pattern:
     * <pre>
     *   if(!job.lockKey("lockName")){
     *      job.addLockKey("lockName");
     *      return JobState.CONTINUE("Waiting for lock");
     *   }
     * </pre>
     *
     * So the job will not be called until "lockName" key will not be released - by calling unlockKey or by
     * completion of helding job.
     *
     * @param lockKey key to lock
     * @param id locked job id
     * @return
     */
    public boolean addLockKey(String lockKey, long id) {
        return 1==jt.update(addLockKeyQry, lockKey, id);
    }

    /**
     * Removes lock key. See {@link addLockKey}
     * @param lockKey
     * @param id
     * @return
     */
    public boolean removeLockKeyInJob(String lockKey, long id) {
        return 1==jt.update(removeLockKeyInJobQry, lockKey, id);
    }

    /**
     * Change job context of already submitted job.
     * @param jobId id of the job to change context
     * @param changer function to change context. It receives the context as string and must return modified value
     */
    public void changeContext(long jobId, Function<String, String> changer) {
        jt.update(setContextQry, changer.apply(jt.queryForObject(getContextQry, String.class, jobId)), jobId);
    }

    /**
     * Change parameters of already submitted job.
     * @param jobId id of the job to change context
     * @param changer function to change parameters. It receives the parameters as string and must return modified value
     */
    public void changeParameters(long jobId, Function<String, String> changer) {
        jt.update(setParametersQry, changer.apply(jt.queryForObject(getParametersQry, String.class, jobId)), jobId);
    }

    /**
     * Change parameters of already submitted job.
     * @param handler some GenericJobHandler to change parameters
     * @param jobId id of the job to change context
     * @param changer - function to change parameters. It receives the parameters as parameter of type P of GenericJobHandler&lt;P,C&gt;
     *                and must return modified value
     */
    public <P,C> void changeParameters(GenericJobHandler<P,C> handler, long jobId, Function<P, P> changer){
        changeParameters(jobId, s->{
            try {
                return getOm().writeValueAsString(changer.apply(getOm().readValue(s, handler.getPClass())));
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        });
    }

    /**
     * Change context of already submitted job.
     * @param handler some GenericJobHandler to change parameters
     * @param jobId id of the job to change context
     * @param changer function to change parameters. It receives the parameters as parameter of type C of GenericJobHandler&lt;P,C&gt;
     *                and must return modified value
     */
    public <P,C> void changeContext(GenericJobHandler<P,C> handler, long jobId, Function<C, C> changer){
        changeParameters(jobId, s->{
            try {
                return getOm().writeValueAsString(changer.apply(getOm().readValue(s, handler.getCClass())));
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        });
    }

}
