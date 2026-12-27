// A program that `tests/copying.rs` starts in the place of `ssh`. It runs `yonder serve` and stops it
// just before a system call that changes a file.
//
// Usage: tracer <number> <file> <program> [argument...]
//
// The number says which of these calls it waits for, from 1. It then kills the program, if the file is
// empty. Otherwise it creates the file, as another program can do at that moment, and lets the program
// go on. It prints on standard error what it did.
#define _GNU_SOURCE
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/ptrace.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

// Whether a system call can change what a file or a directory holds.
static int is_change(long call, const uint64_t *arguments) {
  switch (call) {
  case SYS_write:
    // The pipes to the client are no files.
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
  pid_t program = fork();
  if (program == 0) {
    ptrace(PTRACE_TRACEME, 0, 0, 0);
    raise(SIGSTOP);
    execv(arguments[3], arguments + 3);
    _exit(127);
  }
  // The program has its own copies.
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
      if (info.op == PTRACE_SYSCALL_INFO_ENTRY && is_change((long)info.entry.nr, info.entry.args) &&
          ++seen == wanted) {
        if (path[0] == '\0') {
          // The client notices the end at once, and the test then reads this.
          dprintf(2, "tracer: killed\n");
          kill(program, SIGKILL);
          while (waitpid(-1, &status, __WALL) > 0) {}
          return 0;
        }
        create(path);
      }
      signal = 0;
    } else if (signal == SIGTRAP || signal == SIGSTOP) {
      // The start of a program or a thread.
      signal = 0;
    }
    ptrace(PTRACE_SYSCALL, thread, 0, signal);
  }
}
