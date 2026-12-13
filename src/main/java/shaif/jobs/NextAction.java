package shaif.jobs;

/**
 * Helper class for typical usage
 * <pre>
 * enum Stage { INIT, PROCEED, ..., FINALIZE, DONE}
 * public static class Parameters {}
 * public static class Contexnt {
 *     Stage stage;
 *     ....
 * }
 * @Override
 * public JobState realExecute(Job job, Parameters p, Context c) throws Exception {
 *  NextAction&lt;Stage&gt; rv = switch(c.stage){
 *     case INIT ->{
 *         ....
 *         yield new NextAction(Stage.PROCEED, JobState.CONTINUE("Proceed with work");
 *     }
 *     case PROCEED -> {
 *         ....
 *         yield new NextAction(Stage.FINALIZE, JobState.CONTINUE("Finalize");
 *     }
 *     case FINALIZE -> {
 *         yield new NextAction(Stage.DONE, JobState.DONE("Done"));
 *     };
 *     c.stage = rv.stage;
 *     return rv.jobState;
 * }
 * </pre>
 * @param <T>
 */
public class NextAction<T> {
    public T stage;
    public JobState jobState;

    public NextAction(T stage, JobState jobState) {
        this.stage = stage;
        this.jobState = jobState;
    }
}
