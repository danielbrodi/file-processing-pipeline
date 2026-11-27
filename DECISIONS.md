# Design decisions

## Large File Handling

**Open.** How will uploads and processing steps keep memory bounded for files up to 100 MB? Identify what is buffered, what is streamed or written to disk, and how peak usage is verified.

## Step Failure Strategy

**Open.** Which failures can be retried, when should a job stop, and what happens to later steps? Describe what survives a worker crash, including a crash between writing an output and recording step completion.

## File Cleanup Strategy

**Open.** When can inputs, intermediate artifacts, incomplete writes, and final outputs be deleted? Explain how expiration is configured and how missed cleanup resumes after an interruption.

## Progress Tracking

**Open.** What progress can each step measure, how often should it be persisted, and what overhead does reporting add?

## One Thing I Would Do Differently With More Time

**Open until implementation review.** Which simplification had the most significant observed cost, and what change would address it?
