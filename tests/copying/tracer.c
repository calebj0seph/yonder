// Helper invoked by the `ssh` wrapper in `tests/copying.rs` to run `yonder serve` under `ptrace` and
// stop it just before a system call that modifies a file or directory.
//
// Usage: tracer <number> <file> <program> [argument...]
//
// `<number>` is the 1-based index of the modifying system call to wait for. With 0, the tracer waits
// for the call that creates a directory with `<file>`'s basename, regardless of its index. With 0 and an
// empty `<file>`, it stops nothing and logs every call that flushes, moves or deletes an entry. Once that
// call is reached, the tracer kills `<program>` if `<file>` is an empty string. Otherwise it creates
// `<file>`, as another program could at that moment, and lets `<program>` continue. It reports what it
// did on standard error.
#define _GNU_SOURCE
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ptrace.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <unistd.h>

// Returns whether a system call can modify a file or directory.
static int is_change(long call, const uint64_t *arguments) {
  switch (call) {
  case SYS_write:
    // Skip writes to standard streams, which are not files in the data root.
    return arguments[0] > 2;
  case SYS_openat:
    return (arguments[2] & O_CREAT) != 0;
  case SYS_pwrite64:
  case SYS_ftruncate:
  case SYS_fallocate:
  case SYS_fsync:
  case SYS_fdatasync:
  case SYS_mkdirat:
  case SYS_symlinkat:
  case SYS_unlinkat:
#ifdef SYS_renameat
  case SYS_renameat:
#endif
  case SYS_renameat2:
  case SYS_fchmod:
    return 1;
#ifdef SYS_rename
  case SYS_rename:
  case SYS_unlink:
  case SYS_mkdir:
    return 1;
#endif
  default:
    return 0;
  }
}

// Returns whether the stopped thread's system call creates a directory named `name`.
static int makes_directory(pid_t thread, long call, const uint64_t *arguments, const char *name) {
  uint64_t address = 0;
  if (call == SYS_mkdirat) address = arguments[1];
#ifdef SYS_mkdir
  if (call == SYS_mkdir) address = arguments[0];
#endif
  if (address == 0) return 0;
  char found[256] = {0};
  struct iovec here = {found, strlen(name) + 1};
  struct iovec there = {(void *)address, here.iov_len};
  if (here.iov_len > sizeof found) return 0;
  return process_vm_readv(thread, &here, 1, &there, 1, 0) > 0 && strcmp(found, name) == 0;
}

// Writes the path behind an open descriptor of the stopped thread to `path`.
static void path_of(pid_t thread, uint64_t descriptor, char path[PATH_MAX]) {
  char link[64];
  snprintf(link, sizeof link, "/proc/%d/fd/%d", thread, (int)descriptor);
  ssize_t length = readlink(link, path, PATH_MAX - 1);
  path[length < 0 ? 0 : length] = '\0';
}

// Logs the stopped thread's system call if it flushes, moves or deletes an entry.
static void log_call(pid_t thread, long call, const uint64_t *arguments) {
  char path[PATH_MAX], other_path[PATH_MAX], name[256] = {0}, other_name[256] = {0};
  struct iovec here[] = {{name, sizeof name - 1}, {other_name, sizeof other_name - 1}};
  struct iovec there[] = {{(void *)arguments[1], here[0].iov_len}, {(void *)arguments[3], here[1].iov_len}};
  path_of(thread, arguments[0], path);
  switch (call) {
  case SYS_fsync:
  case SYS_fdatasync:
    dprintf(2, "flush %s\n", path);
    break;
  case SYS_unlinkat:
    process_vm_readv(thread, here, 1, there, 1, 0);
    dprintf(2, "delete %s/%s\n", path, name);
    break;
#ifdef SYS_renameat
  case SYS_renameat:
#endif
  case SYS_renameat2:
    process_vm_readv(thread, here, 1, there, 1, 0);
    process_vm_readv(thread, here + 1, 1, there + 1, 1, 0);
    path_of(thread, arguments[2], other_path);
    dprintf(2, "move %s/%s to %s/%s\n", path, name, other_path, other_name);
    break;
  }
}

static void create(const char *path) {
  int file = open(path, O_CREAT | O_EXCL | O_WRONLY, 0644);
  if (file < 0) {
    dprintf(2, "tracer: found a file\n");
    return;
  }
  if (write(file, "someone's", 9) != 9) _exit(2);
  close(file);
  dprintf(2, "tracer: created\n");
}

int main(int count, char **arguments) {
  if (count < 4) return 2;
  long wanted = atol(arguments[1]);
  const char *path = arguments[2];
  int only_logs = wanted == 0 && path[0] == '\0';
  pid_t program = fork();
  if (program == 0) {
    ptrace(PTRACE_TRACEME, 0, 0, 0);
    raise(SIGSTOP);
    execv(arguments[3], arguments + 3);
    _exit(127);
  }
  // The traced child inherited its own copies of stdin and stdout.
  close(0);
  close(1);
  int status;
  if (waitpid(program, &status, 0) != program) return 2;
  long options = PTRACE_O_TRACECLONE | PTRACE_O_TRACESYSGOOD | PTRACE_O_EXITKILL | PTRACE_O_TRACEEXEC;
  if (ptrace(PTRACE_SETOPTIONS, program, 0, options) != 0) {
    perror("tracer");
    return 2;
  }
  ptrace(PTRACE_SYSCALL, program, 0, 0);

  long seen = 0;
  for (;;) {
    pid_t thread = waitpid(-1, &status, __WALL);
    if (thread < 0) return 0;
    if (WIFEXITED(status) || WIFSIGNALED(status)) {
      if (thread == program) return 0;
      continue;
    }
    int signal = WSTOPSIG(status);
    if (signal == (SIGTRAP | 0x80)) {
      struct __ptrace_syscall_info info;
      ptrace(PTRACE_GET_SYSCALL_INFO, thread, sizeof info, &info);
      long call = (long)info.entry.nr;
      if (info.op == PTRACE_SYSCALL_INFO_ENTRY && only_logs) {
        log_call(thread, call, info.entry.args);
      } else if (info.op == PTRACE_SYSCALL_INFO_ENTRY && is_change(call, info.entry.args) &&
          (wanted == 0 ? makes_directory(thread, call, info.entry.args, strrchr(path, '/') + 1)
                       : ++seen == wanted)) {
        if (path[0] == '\0') {
          // Log before killing because the client sees the exit immediately and the test then reads the log.
          dprintf(2, "tracer: killed\n");
          kill(program, SIGKILL);
          while (waitpid(-1, &status, __WALL) > 0) {}
          return 0;
        }
        create(path);
        // Trigger only once, because the next flush can reuse the same connection.
        wanted = -1;
      }
      signal = 0;
    } else if (signal == SIGTRAP || signal == SIGSTOP) {
      // Stop generated by starting a program or a new thread, so do not forward it.
      signal = 0;
    }
    ptrace(PTRACE_SYSCALL, thread, 0, signal);
  }
}
