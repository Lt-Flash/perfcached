/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* lineedit.c - see lineedit.h.  One static editor instance: perfcli is single-threaded. */
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <termios.h>
#include <unistd.h>
#include <sys/ioctl.h>

#include "lineedit.h"

static char buf[LE_LINE_MAX];
static size_t len, pos, off;           /* text, cursor, display window */
static const char *le_prompt;
static size_t plen, cols;

static char *hist[LE_HIST_MAX];
static int hist_n;                     /* entries in the ring */
static int hist_idx;                   /* -1 = editing a fresh line */
static char stash[LE_LINE_MAX];        /* the fresh line while browsing */
static char *hist_path;

/* ---- terminal ---------------------------------------------------------- */

static struct termios t_saved;
static volatile sig_atomic_t t_raw;
static int t_hooked;

static void tty_restore(void)
{
	if (t_raw) {
		tcsetattr(0, TCSADRAIN, &t_saved);
		t_raw = 0;
	}
}

/* a kill from outside: an atexit handler does not run on a signal death, and the terminal would
 * be left raw and without echo - put it back, then die of the same signal (tcsetattr is
 * async-signal-safe; SA_RESETHAND made the disposition the default again) */
static void tty_signal(int sig)
{
	tty_restore();
	raise(sig);
}

/* once per process: the exit hook and the signals that end it while the line is raw; a signal
 * the program already handles or ignores is left as it is */
static void tty_hook(void)
{
	static const int sigs[] = { SIGTERM, SIGHUP, SIGINT };
	size_t i;

	if (t_hooked)
		return;
	t_hooked = 1;
	atexit(tty_restore);
	for (i = 0; i < sizeof sigs / sizeof sigs[0]; i++) {
		struct sigaction sa, old;

		if (sigaction(sigs[i], NULL, &old) != 0 || old.sa_handler != SIG_DFL ||
		    (old.sa_flags & SA_SIGINFO))
			continue;
		memset(&sa, 0, sizeof sa);
		sa.sa_handler = tty_signal;
		sa.sa_flags = SA_RESETHAND;
		sigemptyset(&sa.sa_mask);
		sigaction(sigs[i], &sa, NULL);
	}
}

static int tty_raw(void)
{
	struct termios t;

	if (tcgetattr(0, &t_saved) != 0)
		return -1;
	tty_hook();
	t = t_saved;
	t.c_iflag &= ~(tcflag_t)(IXON | ICRNL | BRKINT | INPCK | ISTRIP);
	t.c_lflag &= ~(tcflag_t)(ECHO | ICANON | IEXTEN | ISIG);
	t.c_cc[VMIN] = 1;
	t.c_cc[VTIME] = 0;
	/* raw from before the set: a signal that lands just after it must find the flag up and
	 * give the terminal back (restoring t_saved after a set that failed does no harm) */
	t_raw = 1;
	if (tcsetattr(0, TCSADRAIN, &t) != 0) {
		t_raw = 0;
		return -1;
	}
	return 0;
}

static void tput(const char *s, size_t n)
{
	size_t o = 0;

	while (o < n) {
		ssize_t r = write(2, s + o, n - o);

		if (r <= 0)
			return;
		o += (size_t)r;
	}
}

static void tputs0(const char *s) { tput(s, strlen(s)); }

/* ---- reverse-i-search (Ctrl-R) ---------------------------------------- */

static char se_q[256];                 /* the search query */
static size_t se_qlen;
static int se_idx;                     /* current match, -1 = none */

static void refresh(void);

static void search_refresh(void)
{
	char head[300];
	size_t n;

	n = (size_t)snprintf(head, sizeof head,
		"\r\x1b[0K(reverse-i-search)`%.*s': ", (int)se_qlen, se_q);
	tput(head, n);
	if (se_idx >= 0)
		tputs0(hist[se_idx]);
}

/* newest match at or below @from containing the query; -1 = none */
static int search_back(int from)
{
	int i;

	se_q[se_qlen] = 0;
	for (i = from; i >= 0; i--)
		if (strstr(hist[i], se_q))
			return i;
	return -1;
}

/* adopt the current match into the edit buffer */
static void search_accept(void)
{
	if (se_idx >= 0) {
		snprintf(buf, sizeof buf, "%s", hist[se_idx]);
		len = pos = strlen(buf);
		off = 0;
	}
	refresh();
}

/* ---- characters: the line is UTF-8, the cursor and the window move by character ---- */

static int is_cont(unsigned char c)
{
	return (c & 0xC0) == 0x80;         /* a UTF-8 continuation byte */
}

/* the start of the character before @p */
static size_t char_prev(size_t p)
{
	if (p == 0)
		return 0;
	p--;
	while (p > 0 && is_cont((unsigned char)buf[p]))
		p--;
	return p;
}

/* the start of the character after the one at @p */
static size_t char_next(size_t p)
{
	if (p >= len)
		return len;
	p++;
	while (p < len && is_cont((unsigned char)buf[p]))
		p++;
	return p;
}

/* the terminal columns buf[a, b) takes: one per character (its lead byte), not one per byte */
static size_t char_cols(size_t a, size_t b)
{
	size_t n = 0;

	for (; a < b; a++)
		n += !is_cont((unsigned char)buf[a]);
	return n;
}

/* redraw: prompt + the visible window of the line + cursor placement */
static void refresh(void)
{
	char tail[48];
	size_t width = cols > plen + 2 ? cols - plen - 1 : 8, show, c, e;

	if (pos < off)
		off = pos;
	/* the window starts on a character and holds the cursor */
	c = char_cols(off, pos);
	while (c >= width && off < pos) {
		size_t n = char_next(off);

		c -= char_cols(off, n);
		off = n;
	}
	for (e = off, show = 0; e < len && show < width; show++)
		e = char_next(e);
	show = e - off;

	tputs0("\r");
	tput(le_prompt, plen);
	tput(buf + off, show);
	snprintf(tail, sizeof tail, "\x1b[0K\r\x1b[%zuC", plen + c);
	tputs0(tail);
}

/* ---- history ----------------------------------------------------------- */

void le_history_add(const char *line)
{
	if (!*line)
		return;
	if (hist_n && !strcmp(hist[hist_n - 1], line))
		return;                        /* consecutive duplicate */
	if (hist_n == LE_HIST_MAX) {
		free(hist[0]);
		memmove(hist, hist + 1, sizeof hist[0] * (LE_HIST_MAX - 1));
		hist_n--;
	}
	hist[hist_n++] = strdup(line);
	if (hist_path) {
		int fd = open(hist_path, O_WRONLY | O_CREAT | O_APPEND, 0600);

		if (fd >= 0) {
			if (write(fd, line, strlen(line)) < 0 ||
			        write(fd, "\n", 1) < 0) { /* best effort */ }
			close(fd);
		}
	}
}

void le_history_load(const char *path)
{
	FILE *f = fopen(path, "r");
	char l[LE_LINE_MAX];

	hist_path = strdup(path);
	if (!f)
		return;
	while (fgets(l, sizeof l, f)) {
		char *nl = strchr(l, '\n');

		if (nl)
			*nl = 0;
		if (*l) {
			char *save = hist_path;

			hist_path = NULL;      /* load must not re-append */
			le_history_add(l);
			hist_path = save;
		}
	}
	fclose(f);
}

static void hist_show(int idx)
{
	if (hist_idx == -1 && idx != -1) {
		memcpy(stash, buf, len);       /* leaving the fresh line */
		stash[len] = 0;
	}
	hist_idx = idx;
	if (idx == -1)
		snprintf(buf, sizeof buf, "%s", stash);
	else
		snprintf(buf, sizeof buf, "%s", hist[idx]);
	len = pos = strlen(buf);
	off = 0;
	refresh();
}

/* ---- editing primitives ------------------------------------------------ */

static void ins(char c)
{
	if (len >= LE_LINE_MAX - 1)
		return;
	memmove(buf + pos + 1, buf + pos, len - pos);
	buf[pos++] = c;
	len++;
	refresh();
}

/* the whole character at @at, all of its bytes */
static void del_at(size_t at)
{
	size_t e;

	if (at >= len)
		return;
	e = char_next(at);
	memmove(buf + at, buf + e, len - e);
	len -= e - at;
	refresh();
}

static void kill_word(void)
{
	size_t e = pos;

	while (pos > 0 && buf[pos - 1] == ' ')
		pos--;
	while (pos > 0 && buf[pos - 1] != ' ')
		pos--;
	memmove(buf + pos, buf + e, len - e);
	len -= e - pos;
	refresh();
}

/* the rest of a key's escape sequence, read whole so that a key not handled here leaves nothing
 * behind in the line: ESC [ then parameter and intermediate bytes (0x20-0x3F) up to one final
 * byte (0x40-0x7E), or ESC O and one byte.  Returns the final byte, 0 for a lone ESC or anything
 * that is not a sequence; @num is the first number among the parameters (ESC [ 3 ~ is 3).  A
 * terminal writes a sequence in one go: an ESC with nothing after it for 50 ms is a key alone */
static int esc_read(int *num)
{
	struct pollfd pf = { .fd = 0, .events = POLLIN };
	unsigned char c;
	int first = 1;

	*num = 0;
	if (poll(&pf, 1, 50) <= 0 || read(0, &c, 1) != 1)
		return 0;
	if (c == 'O')
		return read(0, &c, 1) == 1 ? c : 0;
	if (c != '[')
		return 0;                      /* Alt-<key>: dropped, as it always was */
	for (;;) {
		if (read(0, &c, 1) != 1)
			return 0;
		if (c >= 0x40 && c <= 0x7E)
			return c;
		if (c < 0x20 || c > 0x3F)
			return 0;              /* not a sequence after all */
		if (c == ';')
			first = 0;
		else if (first && c >= '0' && c <= '9' && *num < 100000)
			*num = *num * 10 + (c - '0');
	}
}

/* ---- the read loop ----------------------------------------------------- */

char *le_readline(const char *prompt)
{
	struct winsize ws;

	le_prompt = prompt;
	plen = strlen(prompt);
	cols = 80;
	if (ioctl(2, TIOCGWINSZ, &ws) == 0 && ws.ws_col > 0)
		cols = ws.ws_col;
	if (tty_raw() != 0) {              /* not a tty after all: plain read */
		if (!fgets(buf, sizeof buf, stdin))
			return NULL;
		len = strlen(buf);
		while (len && (buf[len - 1] == '\n' || buf[len - 1] == '\r'))
			buf[--len] = 0;
		return buf;
	}

	len = pos = off = 0;
	buf[0] = 0;
	hist_idx = -1;
	refresh();

	for (;;) {
		unsigned char c;
		ssize_t r = read(0, &c, 1);

		if (r <= 0) {
			tty_restore();
			return NULL;
		}
		switch (c) {
		case 13: case 10:              /* Enter */
			buf[len] = 0;
			tty_restore();
			tputs0("\r\n");
			return buf;
		case 3:                        /* Ctrl-C: discard the line */
			tputs0("^C\r\n");
			len = pos = off = 0;
			buf[0] = 0;
			hist_idx = -1;
			refresh();
			break;
		case 4:                        /* Ctrl-D */
			if (len == 0) {
				tty_restore();
				tputs0("\r\n");
				return NULL;
			}
			del_at(pos);
			break;
		case 127: case 8:              /* Backspace */
			if (pos > 0) {
				pos = char_prev(pos);
				del_at(pos);
			}
			break;
		case 1:  pos = 0; refresh(); break;             /* Ctrl-A */
		case 5:  pos = len; refresh(); break;           /* Ctrl-E */
		case 2:  pos = char_prev(pos); refresh(); break; /* Ctrl-B */
		case 6:  pos = char_next(pos); refresh(); break; /* Ctrl-F */
		case 11: len = pos; buf[len] = 0; refresh(); break; /* ^K */
		case 21:                       /* Ctrl-U: kill the whole line */
			memmove(buf, buf + pos, len - pos);
			len -= pos;
			pos = 0;
			refresh();
			break;
		case 23: kill_word(); break;   /* Ctrl-W */
		case 12:                       /* Ctrl-L: clear screen */
			tputs0("\x1b[H\x1b[2J");
			refresh();
			break;
		case 18: {                     /* Ctrl-R: reverse-i-search */
			se_qlen = 0;
			se_idx = hist_n ? search_back(hist_n - 1) : -1;
			search_refresh();
			for (;;) {
				unsigned char sc;

				if (read(0, &sc, 1) != 1)
					break;
				if (sc == 18) {        /* next older match */
					if (se_idx > 0) {
						int m = search_back(se_idx - 1);

						if (m >= 0)
							se_idx = m;
					}
				} else if (sc == 127 || sc == 8) {
					if (se_qlen) {
						se_qlen--;
						se_idx = search_back(hist_n - 1);
					}
				} else if (sc == 27 || sc == 7) {
					/* ESC / Ctrl-G: cancel, keep the line; an arrow
					 * key's sequence cancels too, its tail not typed */
					int num;

					if (sc == 27)
						(void)esc_read(&num);
					refresh();
					goto search_done;
				} else if (sc == 13 || sc == 10) {
					/* accept AND submit */
					search_accept();
					buf[len] = 0;
					tty_restore();
					tputs0("\r\n");
					return buf;
				} else if (sc >= 32 && se_qlen < sizeof se_q - 1) {
					se_q[se_qlen++] = (char)sc;
					se_idx = search_back(hist_n - 1);
				} else {
					/* any other key: accept into the buffer,
					 * back to normal editing */
					search_accept();
					goto search_done;
				}
				search_refresh();
			}
search_done:
			break; }
		case 16:                       /* Ctrl-P: history prev */
			if (hist_n && hist_idx != 0)
				hist_show(hist_idx == -1 ? hist_n - 1
					: hist_idx - 1);
			break;
		case 14:                       /* Ctrl-N: history next */
			if (hist_idx != -1)
				hist_show(hist_idx + 1 < hist_n ?
					hist_idx + 1 : -1);
			break;
		case 27: {                     /* ESC sequences */
			int num;

			switch (esc_read(&num)) {
			case 'A':                      /* Up */
				if (hist_n && hist_idx != 0)
					hist_show(hist_idx == -1 ?
						hist_n - 1 : hist_idx - 1);
				break;
			case 'B':                      /* Down */
				if (hist_idx != -1)
					hist_show(hist_idx + 1 < hist_n ?
						hist_idx + 1 : -1);
				break;
			/* with modifiers (ESC [ 1 ; 5 C is Ctrl-Right) as without */
			case 'C': pos = char_next(pos); refresh(); break;
			case 'D': pos = char_prev(pos); refresh(); break;
			case 'H': pos = 0; refresh(); break;
			case 'F': pos = len; refresh(); break;
			case '~':                      /* Delete, Home, End; F5 and the rest: nothing */
				if (num == 3)
					del_at(pos);
				else if (num == 1 || num == 7) {
					pos = 0;
					refresh();
				} else if (num == 4 || num == 8) {
					pos = len;
					refresh();
				}
				break;
			}
			break; }
		default:
			if (c >= 32 || c >= 0x80)
				ins((char)c);
		}
	}
}
