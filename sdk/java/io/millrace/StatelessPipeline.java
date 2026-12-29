package io.millrace;

public final class StatelessPipeline extends Pipeline {
    public StatelessPipeline(String job) { this(job, "v1"); }
    public StatelessPipeline(String job, String revision) { super(job, revision, true); }
}
