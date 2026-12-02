/*
 * The builder of a REAPI action's derivation (nixidae/nixidae#1599).
 *
 * $manifestPath holds records of `<tag><length>:<bytes>`:
 *   D  an input directory, then S: the store path of its entries, empty for none
 *   W  the working directory
 *   A  an argument of the command, E  a variable of its environment (K=V)
 *   T  the seconds it may take
 *   O  an output path, relative to the working directory
 *
 * Every input file is a file of the build's own, not a link into the store: a
 * command that copies or archives a directory takes its bytes. Every time is 1,
 * as in the store.
 *
 * $out/exit is the exit status, or `timeout`; $out/stdout and $out/stderr what
 * the command wrote; $out/N output N, a file, a symlink or a directory, where
 * the command made one. A command that fails is a build that succeeds: its
 * outputs are the client's too. A fault of the runner itself fails the build,
 * and the server reports it as its own error, never as the command's.
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/sendfile.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <poll.h>
#include <time.h>
#include <unistd.h>

enum { FAULT = 125 };

static void die(const char *what, const char *path) {
  fprintf(stderr, "pynixd-reapi: %s '%s': %s\n", what, path, strerror(errno));
  exit(FAULT);
}

static void refuse(const char *what, const char *path) {
  fprintf(stderr, "pynixd-reapi: %s '%s'\n", what, path);
  exit(FAULT);
}

struct list {
  char **at;
  size_t count, room;
};

static void push(struct list *list, char *value) {
  if (list->count + 1 >= list->room) {
    list->room = list->room ? list->room * 2 : 64;
    list->at = realloc(list->at, list->room * sizeof *list->at);
    if (!list->at) die("out of memory", "");
  }
  list->at[list->count++] = value;
  list->at[list->count] = NULL;
}

static char *slurp(const char *path, size_t *size) {
  int fd = open(path, O_RDONLY | O_CLOEXEC);
  struct stat st;
  if (fd < 0 || fstat(fd, &st) < 0) die("reading", path);
  char *data = malloc(st.st_size + 1);
  if (!data) die("out of memory", path);
  for (*size = 0; *size < (size_t)st.st_size;) {
    ssize_t n = read(fd, data + *size, st.st_size - *size);
    if (n <= 0) die("reading", path);
    *size += n;
  }
  close(fd);
  data[*size] = 0;
  return data;
}

static void make_directories(const char *path) {
  char copy[PATH_MAX];
  if (snprintf(copy, sizeof copy, "%s", path) >= (int)sizeof copy) refuse("path too long", path);
  for (char *p = copy + 1; *p; p++) {
    if (*p != '/') continue;
    *p = 0;
    if (mkdir(copy, 0755) < 0 && errno != EEXIST) die("mkdir", copy);
    *p = '/';
  }
  if (*copy && mkdir(copy, 0755) < 0 && errno != EEXIST) die("mkdir", copy);
}

static void make_parents(const char *path) {
  char copy[PATH_MAX];
  snprintf(copy, sizeof copy, "%s", path);
  char *slash = strrchr(copy, '/');
  if (!slash || slash == copy) return;
  *slash = 0;
  make_directories(copy);
}

static void copy_file(int from_at, const char *from, int to_at, const char *to, mode_t mode, int dated) {
  int in = openat(from_at, from, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
  int out = openat(to_at, to, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, mode);
  struct stat st;
  if (in < 0 || fstat(in, &st) < 0) die("reading", from);
  if (out < 0) die("writing", to);
  for (off_t left = st.st_size; left > 0;) {
    ssize_t n = copy_file_range(in, NULL, out, NULL, left, 0);
    if (n <= 0) n = sendfile(out, in, NULL, left);
    if (n <= 0) die("copying", from);
    left -= n;
  }
  if (dated) {
    const struct timespec times[2] = {{.tv_sec = 1}, {.tv_sec = 1}};
    if (futimens(out, times) < 0) die("utimens", to);
  }
  if (close(out) < 0) die("writing", to);
  close(in);
}

static void copy_link(int from_at, const char *from, int to_at, const char *to) {
  char target[PATH_MAX];
  ssize_t size = readlinkat(from_at, from, target, sizeof target - 1);
  if (size < 0) die("readlink", from);
  target[size] = 0;
  if (symlinkat(target, to_at, to) < 0) die("symlink", to);
}

static int open_directory(int at, const char *path) {
  int fd = openat(at, path, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
  if (fd < 0) die("open", path);
  return fd;
}

/* Files and symlinks of a store path; an input tree has a store path for each of its directories. */
static void populate(const char *directory, const char *files) {
  if (*directory) make_directories(directory);
  if (!*files) return;
  int from = open_directory(AT_FDCWD, files), to = open_directory(AT_FDCWD, *directory ? directory : ".");
  DIR *stream = fdopendir(dup(from));
  if (!stream) die("opendir", files);
  struct dirent *entry;
  while ((entry = readdir(stream))) {
    if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, "..")) continue;
    struct stat st;
    if (fstatat(from, entry->d_name, &st, AT_SYMLINK_NOFOLLOW) < 0) die("stat", entry->d_name);
    if (S_ISLNK(st.st_mode))
      copy_link(from, entry->d_name, to, entry->d_name);
    else
      copy_file(from, entry->d_name, to, entry->d_name, st.st_mode & 0111 ? 0555 : 0444, 1);
  }
  closedir(stream);
  close(from);
  close(to);
}

/* An output: 0 when the command made none. */
static int take(int from_at, const char *from, int to_at, const char *to) {
  struct stat st;
  if (fstatat(from_at, from, &st, AT_SYMLINK_NOFOLLOW) < 0) {
    if (errno == ENOENT || errno == ENOTDIR) return 0;
    die("output", from);
  }
  if (S_ISREG(st.st_mode)) {
    copy_file(from_at, from, to_at, to, st.st_mode & 0111 ? 0755 : 0644, 0);
  } else if (S_ISLNK(st.st_mode)) {
    copy_link(from_at, from, to_at, to);
  } else if (S_ISDIR(st.st_mode)) {
    if (mkdirat(to_at, to, 0755) < 0) die("mkdir", to);
    int in = open_directory(from_at, from), out = open_directory(to_at, to);
    DIR *stream = fdopendir(dup(in));
    if (!stream) die("opendir", from);
    struct dirent *entry;
    while ((entry = readdir(stream)))
      if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..")) take(in, entry->d_name, out, entry->d_name);
    closedir(stream);
    close(in);
    close(out);
  } else {
    refuse("output is no file, directory or symlink", from);
  }
  return 1;
}

/* The program of a command with no slash in it, in the PATH of the command itself, or as `execvp` finds it. */
static const char *program(struct list *arguments, struct list *environment) {
  static char found[PATH_MAX];
  const char *name = arguments->at[0], *path = "/bin:/usr/bin";
  if (strchr(name, '/')) return name;
  for (size_t i = 0; i < environment->count; i++)
    if (!strncmp(environment->at[i], "PATH=", 5)) path = environment->at[i] + 5;
  while (path) {
    size_t length = strcspn(path, ":");
    snprintf(found, sizeof found, "%.*s%s%s", (int)length, path, length ? "/" : "", name);
    struct stat st;
    if (!stat(found, &st) && S_ISREG(st.st_mode) && !access(found, X_OK)) return found;
    path = path[length] ? path + length + 1 : NULL;
  }
  return NULL;
}

/* The exit status as a shell gives it, or -1: it took longer than *seconds*. */
static int run(struct list *arguments, struct list *environment, int out, int err, long seconds) {
  const char *path = program(arguments, environment);
  pid_t pid = fork();
  if (pid < 0) die("fork", arguments->at[0]);
  if (pid == 0) {
    setpgid(0, 0);
    dup2(out, 1);
    dup2(err, 2);
    if (path) execve(path, arguments->at, environment->at);
    /* The reason on the command's own stderr. */
    int missing = !path || errno == ENOENT;
    dprintf(2, "%s: %s\n", arguments->at[0], path ? strerror(errno) : "command not found");
    _exit(missing ? 127 : 126);
  }
  setpgid(pid, pid);
  if (seconds) {
    struct pollfd ended = {.fd = syscall(SYS_pidfd_open, pid, 0), .events = POLLIN};
    if (ended.fd < 0) die("pidfd_open", arguments->at[0]);
    struct timespec now, until;
    clock_gettime(CLOCK_MONOTONIC, &until);
    until.tv_sec += seconds;
    for (;;) {
      clock_gettime(CLOCK_MONOTONIC, &now);
      long left = (until.tv_sec - now.tv_sec) * 1000 + (until.tv_nsec - now.tv_nsec) / 1000000;
      if (left > 0) {
        int ready = poll(&ended, 1, left > INT_MAX ? INT_MAX : left);
        if (ready > 0) break;
        if (ready < 0 && errno != EINTR) die("poll", arguments->at[0]);
        continue;
      }
      kill(-pid, SIGKILL);
      waitpid(pid, NULL, 0);
      return -1;
    }
    close(ended.fd);
  }
  int status;
  while (waitpid(pid, &status, 0) < 0)
    if (errno != EINTR) die("waitpid", arguments->at[0]);
  return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
}

int main(void) {
  const char *manifest = getenv("manifestPath"), *out = getenv("out");
  if (!manifest || !out) refuse("not in a build", "");
  size_t size;
  char *data = slurp(manifest, &size), *end = data + size;
  char *working = "";
  long seconds = 0;
  struct list arguments = {0}, environment = {0}, outputs = {0}, directories = {0};
  for (char *p = data; p < end;) {
    char tag = *p++, *rest;
    size_t length = strtoul(p, &rest, 10);
    if (rest == p || *rest != ':' || length > (size_t)(end - rest - 1)) refuse("bad manifest", manifest);
    /* The bytes move over their `:`, which leaves room for the terminator. */
    char *value = rest;
    memmove(value, rest + 1, length);
    value[length] = 0;
    p = rest + 1 + length;
    switch (tag) {
    case 'D': case 'S': push(&directories, value); break;
    case 'W': working = value; break;
    case 'A': push(&arguments, value); break;
    case 'E': push(&environment, value); break;
    case 'T': seconds = strtol(value, NULL, 10); break;
    case 'O': push(&outputs, value); break;
    default: refuse("bad manifest", manifest);
    }
  }
  if (!arguments.count) refuse("no command", manifest);
  if (!environment.at && !(environment.at = calloc(1, sizeof *environment.at))) die("out of memory", "");

  if (mkdir("root", 0755) < 0 || chdir("root") < 0) die("mkdir", "root");
  for (size_t i = 0; i + 1 < directories.count; i += 2) populate(directories.at[i], directories.at[i + 1]);
  if (*working) {
    make_directories(working);
    if (chdir(working) < 0) die("chdir", working);
  }
  for (size_t i = 0; i < outputs.count; i++) make_parents(outputs.at[i]);
  char top_of[PATH_MAX];
  const char *top = getenv("NIX_BUILD_TOP");
  snprintf(top_of, sizeof top_of, "%s/root", top ? top : "/build");
  int root = open_directory(AT_FDCWD, top_of);
  for (size_t i = 0; i + 1 < directories.count; i += 2) {
    const struct timespec times[2] = {{.tv_sec = 1}, {.tv_sec = 1}};
    if (utimensat(root, *directories.at[i] ? directories.at[i] : ".", times, 0) < 0) die("utimens", directories.at[i]);
  }

  if (mkdir(out, 0755) < 0) die("mkdir", out);
  if (chdir(out) < 0) die("chdir", out);
  int stdout_fd = open("stdout", O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
  int stderr_fd = open("stderr", O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
  if (stdout_fd < 0 || stderr_fd < 0) die("writing", out);
  char back[PATH_MAX];
  snprintf(back, sizeof back, "%s/%s", top_of, working);
  if (chdir(back) < 0) die("chdir", back);

  int status = run(&arguments, &environment, stdout_fd, stderr_fd, seconds);
  int to = open_directory(AT_FDCWD, out);
  for (size_t i = 0; i < outputs.count; i++) {
    char name[32];
    snprintf(name, sizeof name, "%zu", i);
    take(AT_FDCWD, outputs.at[i], to, name);
  }
  int exit_fd = openat(to, "exit", O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
  if (exit_fd < 0) die("writing", "exit");
  if ((status < 0 ? dprintf(exit_fd, "timeout") : dprintf(exit_fd, "%d", status)) < 0) die("writing", "exit");
  return 0;
}
