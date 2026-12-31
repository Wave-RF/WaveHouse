// A clock CLOCK_OFFSET seconds off, for TestWithTimes_TwoClocks, as a library to preload.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdlib.h>
#include <sys/time.h>
#include <time.h>

int clock_gettime(clockid_t id, struct timespec *t) {
	static int (*real)(clockid_t, struct timespec *);
	if (!real) *(void **)&real = dlsym(RTLD_NEXT, "clock_gettime");
	int failed = real(id, t);
	const char *offset = getenv("CLOCK_OFFSET");
	if (!failed && offset && (id == CLOCK_REALTIME || id == CLOCK_REALTIME_COARSE)) t->tv_sec += atol(offset);
	return failed;
}

time_t time(time_t *out) {
	struct timespec t;
	clock_gettime(CLOCK_REALTIME, &t);
	if (out) *out = t.tv_sec;
	return t.tv_sec;
}

int gettimeofday(struct timeval *out, void *zone) {
	(void)zone;
	struct timespec t;
	clock_gettime(CLOCK_REALTIME, &t);
	out->tv_sec = t.tv_sec;
	out->tv_usec = t.tv_nsec / 1000;
	return 0;
}
