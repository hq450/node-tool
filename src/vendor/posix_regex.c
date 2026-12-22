#include <regex.h>
#include <stdlib.h>

void *fss_regex_compile(const char *pattern) {
    regex_t *re = (regex_t *)calloc(1, sizeof(regex_t));
    if (!re) return NULL;
    if (regcomp(re, pattern, REG_EXTENDED | REG_ICASE | REG_NOSUB) != 0) {
        free(re);
        return NULL;
    }
    return re;
}

int fss_regex_match(const void *handle, const char *text) {
    if (!handle || !text) return 0;
    return regexec((const regex_t *)handle, text, 0, NULL, 0) == 0 ? 1 : 0;
}

void fss_regex_free(void *handle) {
    if (!handle) return;
    regfree((regex_t *)handle);
    free(handle);
}
