/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* spawnio.c - see spawnio.h */
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <spawn.h>
#include <string.h>
#include <unistd.h>
#include <sys/wait.h>
#include "spawnio.h"

extern char **environ;

/* one spawn at a time: another thread's child must not inherit this pipe */
static pthread_mutex_t spawn_mx = PTHREAD_MUTEX_INITIALIZER;

int spawn_plain_name(const char *name)
{
	return name && name[0] && !strchr(name, '/') && strcmp(name, ".") &&
		strcmp(name, "..");
}

/* a SIGCHLD ignored (SIG_IGN, or SA_NOCLDWAIT) is inherited across exec from whoever started us:
 * the kernel then reaps zstd itself, waitpid fails with ECHILD and a run that exited 0 reads
 * as failed.  The tools wait for their children, so the default is put back before a spawn;
 * called under spawn_mx */
static void child_wait_default(void)
{
	struct sigaction sa;

	if (sigaction(SIGCHLD, NULL, &sa) != 0)
		return;
	if (sa.sa_handler != SIG_IGN && !(sa.sa_flags & SA_NOCLDWAIT))
		return;
	memset(&sa, 0, sizeof sa);
	sa.sa_handler = SIG_DFL;
	sigemptyset(&sa.sa_mask);
	sigaction(SIGCHLD, &sa, NULL);
}

static int wait_exit(pid_t pid)
{
	int st;

	while (waitpid(pid, &st, 0) < 0)
		if (errno != EINTR)
			return -1;
	return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
}

/* the tools ignore SIGPIPE (a reset connection is an error to report), and an ignored signal is
 * inherited across exec: zstd and tar get the default back, so a reader that stops early ends
 * them as a pipe always has, not with an EPIPE complaint on stderr */
static int child_attr(posix_spawnattr_t *at)
{
	sigset_t def;
	int rc = posix_spawnattr_init(at);

	if (rc != 0)
		return rc;
	sigemptyset(&def);
	sigaddset(&def, SIGPIPE);
	rc = posix_spawnattr_setsigdefault(at, &def);
	if (rc == 0)
		rc = posix_spawnattr_setflags(at, POSIX_SPAWN_SETSIGDEF);
	if (rc != 0)
		posix_spawnattr_destroy(at);
	return rc;
}

int spawn_rd_open(struct spawn_rd *r, const char *path, int zstd)
{
	char *argv[] = { "zstd", "-dc", "-q", "--", (char *)path, NULL };
	posix_spawn_file_actions_t fa;
	posix_spawnattr_t at;
	int fd[2], rc;

	r->f = NULL;
	r->pid = 0;
	if (!zstd)
		return (r->f = fopen(path, "rb")) ? 0 : -1;
	pthread_mutex_lock(&spawn_mx);
	child_wait_default();
	if (pipe(fd) != 0) {
		pthread_mutex_unlock(&spawn_mx);
		return -1;
	}
	fcntl(fd[0], F_SETFD, FD_CLOEXEC);
	fcntl(fd[1], F_SETFD, FD_CLOEXEC);
	/* without the dup zstd would write to our own stdout */
	rc = posix_spawn_file_actions_init(&fa);
	if (rc == 0) {
		rc = posix_spawn_file_actions_adddup2(&fa, fd[1], STDOUT_FILENO);
		if (rc == 0 && (rc = child_attr(&at)) == 0) {
			rc = posix_spawnp(&r->pid, "zstd", &fa, &at, argv, environ);
			posix_spawnattr_destroy(&at);
		}
		posix_spawn_file_actions_destroy(&fa);
	}
	close(fd[1]);
	pthread_mutex_unlock(&spawn_mx);
	if (rc != 0 || !(r->f = fdopen(fd[0], "rb"))) {
		close(fd[0]);
		if (rc == 0)
			wait_exit(r->pid);
		r->pid = 0;
		return -1;
	}
	return 0;
}

int spawn_rd_close(struct spawn_rd *r)
{
	int rc = r->f ? fclose(r->f) : 0;

	r->f = NULL;
	if (r->pid > 0) {
		rc = wait_exit(r->pid) == 0 && rc == 0 ? 0 : -1;
		r->pid = 0;
	}
	return rc;
}

int spawn_run(char *const argv[])
{
	posix_spawnattr_t at;
	pid_t pid;
	int rc;

	pthread_mutex_lock(&spawn_mx);
	child_wait_default();
	rc = child_attr(&at);
	if (rc == 0) {
		rc = posix_spawnp(&pid, argv[0], NULL, &at, argv, environ);
		posix_spawnattr_destroy(&at);
	}
	pthread_mutex_unlock(&spawn_mx);
	return rc != 0 ? -1 : wait_exit(pid);
}
