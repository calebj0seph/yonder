// A library that `tests/sandbox.rs` loads into `yonder serve` with LD_PRELOAD.
//
// It replaces two functions of the C library:
// - `read` makes every attempt below before the first read of standard input, and prints each
//   result on standard error.
// - `syscall` can report another version of Landlock than the kernel's.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

// Prints the result of a call that returns a negative number and sets `errno` when it fails.
static void report(const char *name, int result) {
  const char *text = result >= 0                          ? "allowed"
                     : errno == EACCES || errno == EPERM ? "denied"
                                                          : strerror(errno);
  dprintf(2, "probe: %s = %s\n", name, text);
}

// Returns a path below the directory that an environment variable names.
static const char *path(const char *variable, const char *name) {
  static char paths[2][4096];
  static int next;
  char *path = paths[next++ % 2];
  snprintf(path, sizeof paths[0], "%s/%s", getenv(variable), name);
  return path;
}
#define OUTSIDE(name) path("PROBE_OUTSIDE", name)
#define INSIDE(name) path("PROBE_ROOT", name)

static int start(const char *program) {
  pid_t child = fork();
  if (child == 0) {
    char *arguments[] = {"true", NULL};
    execv(program, arguments);
    // The kernel reports a file without a program only after it allowed the start.
    _exit(errno == ENOEXEC ? 0 : errno);
  }
  int status;
  if (child < 0 || waitpid(child, &status, 0) < 0) return -1;
  errno = WEXITSTATUS(status);
  return errno == 0 ? 0 : -1;
}

static int connect_over_tcp(void) {
  struct sockaddr_in address = {.sin_family = AF_INET,
                                .sin_port = htons(atoi(getenv("PROBE_PORT"))),
                                .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
  return connect(socket(AF_INET, SOCK_STREAM, 0), (void *)&address, sizeof address);
}

static void probe(void) {
  report("create a directory", mkdir(INSIDE("a"), 0700));
  mkdir(INSIDE("b"), 0700);
  report("create a file", open(INSIDE("a/file"), O_CREAT | O_EXCL | O_WRONLY, 0700));
  report("read a file", open(INSIDE("a/file"), O_RDONLY));
  report("truncate a file", truncate(INSIDE("a/file"), 0));
  report("create a symlink", symlink("file", INSIDE("a/link")));
  report("rename into another directory", rename(INSIDE("a/file"), INSIDE("b/file")));
  report("list a directory", open(INSIDE("b"), O_RDONLY | O_DIRECTORY));

  report("read outside", open(OUTSIDE("read"), O_RDONLY));
  report("list outside", open(OUTSIDE(""), O_RDONLY | O_DIRECTORY));
  report("write outside", open(OUTSIDE("write"), O_WRONLY));
  report("truncate outside", truncate(OUTSIDE("truncate"), 0));
  report("create outside", open(OUTSIDE("new"), O_CREAT | O_WRONLY, 0600));
  report("delete outside", unlink(OUTSIDE("delete")));
  report("move out of the root", rename(INSIDE("b/file"), OUTSIDE("file")));
  report("start a program", start("/bin/true"));
  report("connect over TCP", connect_over_tcp());
  report("signal the parent", kill(getppid(), 0));

  close(open(INSIDE("program"), O_CREAT | O_WRONLY, 0700));
  report("start a program from the root", start(INSIDE("program")));

  report("delete a file", unlink(INSIDE("a/link")));
  report("delete a directory", rmdir(INSIDE("a")));
}

ssize_t read(int file, void *buffer, size_t length) {
  static atomic_flag is_done = ATOMIC_FLAG_INIT;
  if (file == 0 && !atomic_flag_test_and_set(&is_done)) probe();
  ssize_t (*original)(int, void *, size_t) = dlsym(RTLD_NEXT, "read");
  return original(file, buffer, length);
}

long syscall(long number, ...) {
  long arguments[6];
  va_list list;
  va_start(list, number);
  for (int index = 0; index < 6; index++) arguments[index] = va_arg(list, long);
  va_end(list);
  const char *version = getenv("PROBE_LANDLOCK_VERSION");
  // Without attributes, this call asks for the version.
  if (version && number == SYS_landlock_create_ruleset && arguments[0] == 0) return atoi(version);
  long (*original)(long, ...) = dlsym(RTLD_NEXT, "syscall");
  return original(number, arguments[0], arguments[1], arguments[2], arguments[3], arguments[4],
                  arguments[5]);
}
