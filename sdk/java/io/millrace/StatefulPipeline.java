package io.millrace;

public final class StatefulPipeline extends Pipeline {
    public StatefulPipeline(String job) { this(job, "v1"); }
    public StatefulPipeline(String job, String revision) { super(job, revision, false); }
}
