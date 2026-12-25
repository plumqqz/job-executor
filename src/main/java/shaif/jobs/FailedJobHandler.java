package shaif.jobs;

/**
 * Marker interface. JobHandler-ы с этим интерфейсом будут вызываться в том случае, если все
 * задачи, от которых они зависят, завершились ИЛИ зафейлились
 */
public interface FailedJobHandler extends JobHandler {
}
