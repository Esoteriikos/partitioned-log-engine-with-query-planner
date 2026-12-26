# For the Linux kernel: fsync on ext4 can succeed for data that a shutdown dropped

**Where it would go:** linux-ext4@vger.kernel.org

**What was seen.** `EXT4_IOC_SHUTDOWN` with `EXT4_GOING_FLAGS_NOLOGFLUSH` stops a volume at once and aborts its journal. An `fsync` that began before the call and ended just after it can return 0, although the data is gone when the volume is mounted again. Six threads each appended to a file of their own and called `fsync` after every write. In 1,000 shutdowns, 60 of 6,000 files were shorter than an `fsync` that ended after the shutdown had said. None was shorter than an `fsync` that ended before it had said.

**How to see it.** As root, on a machine with ext4 and loop devices:

```
go test -c -o plog.test ./cmd/plog
mkdir -p /tmp/ext4
sudo PLOG_EXT4_DIR=/tmp/ext4 ./plog.test -test.run TestExt4ShutdownAlone -test.v
```

The test is in [cmd/plog/powerloss_linux_test.go](../cmd/plog/powerloss_linux_test.go). It uses no code of the engine.

**Likely cause,** from reading `fs/jbd2/journal.c`. `jbd2_complete_transaction()` returns 0 at once if the transaction is neither running nor committing, because it must then have been committed. After an abort it may also have been given up. `jbd2_log_wait_commit()` handles that case by returning `-EIO` whenever the journal is aborted, but this path never gets there.

**Suggested change:**

```diff
 	read_unlock(&journal->j_state_lock);
 	if (!need_to_wait)
-		return 0;
+		return is_journal_aborted(journal) ? -EIO : 0;
 wait_commit:
 	return jbd2_log_wait_commit(journal, tid);
```

Like `jbd2_log_wait_commit()`, this reports an error for a transaction that was committed shortly before the abort. That errs on the safe side.

**Before sending:** build a kernel with the change and run the test above on it.

**Who it matters to.** Not to a machine that loses power, where no `fsync` returns afterwards. It matters to tests that use the shutdown call in place of a power cut, and to a volume whose journal aborts after an I/O error while programs go on running.
