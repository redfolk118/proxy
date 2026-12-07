#define _GNU_SOURCE
#include "http.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#include "net.h"

void sbuf_init(struct sbuf *b) {
    b->data = NULL;
    b->len = b->cap = 0;
}

void sbuf_free(struct sbuf *b) {
    free(b->data);
    sbuf_init(b);
}

int sbuf_add(struct sbuf *b, const char *s, size_t n) {
    if (b->len + n + 1 > b->cap) {
        size_t nc = b->cap ? b->cap * 2 : 256;
        char *p;
        while (nc < b->len + n + 1)
            nc *= 2;
        p = realloc(b->data, nc);
        if (!p)
            return -1;
        b->data = p;
        b->cap = nc;
    }
    memcpy(b->data + b->len, s, n);
    b->len += n;
    b->data[b->len] = 0;
    return 0;
}

int sbuf_addf(struct sbuf *b, const char *fmt, ...) {
    char tmp[512];
    va_list ap;
    int n;

    va_start(ap, fmt);
    n = vsnprintf(tmp, sizeof tmp, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t) n >= sizeof tmp)
        return -1;
    return sbuf_add(b, tmp, (size_t) n);
}

static bool is_alnum(unsigned char c) { return (c >= '0' && c <= '9') || ((c | 0x20) >= 'a' && (c | 0x20) <= 'z'); }

static bool is_tchar(unsigned char c) {
    if (is_alnum(c))
        return true;
    switch (c) {
        case '!':
        case '#':
        case '$':
        case '%':
        case '&':
        case '\'':
        case '*':
        case '+':
        case '-':
        case '.':
        case '^':
        case '_':
        case '`':
        case '|':
        case '~':
            return true;
        default:
            return false;
    }
}

ssize_t http_find_head_end(const char *buf, size_t len, size_t from) {
    size_t i = from > 3 ? from - 3 : 0;
    for (; i + 3 < len; i++)
        if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' && buf[i + 3] == '\n')
            return (ssize_t) (i + 4);
    return -1;
}

static bool valid_value(const char *p, size_t n) {
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char) p[i];
        if ((c < 0x20 && c != '\t') || c == 0x7f)
            return false;
    }
    return true;
}

static int parse_header_lines(const char *p, const char *end, struct http_msg *m) {
    m->nh = 0;
    for (;;) {
        const char *eol = memmem(p, (size_t) (end - p), "\r\n", 2);
        const char *colon, *v, *ve, *q;
        if (!eol)
            return -1;
        if (eol == p)
            return 0;
        if (m->nh >= HTTP_MAX_HEADERS)
            return -1;
        colon = memchr(p, ':', (size_t) (eol - p));
        if (!colon || colon == p)
            return -1;
        for (q = p; q < colon; q++)
            if (!is_tchar((unsigned char) *q))
                return -1;
        v = colon + 1;
        ve = eol;
        while (v < ve && (*v == ' ' || *v == '\t'))
            v++;
        while (ve > v && (ve[-1] == ' ' || ve[-1] == '\t'))
            ve--;
        if (!valid_value(v, (size_t) (ve - v)))
            return -1;
        m->h[m->nh].name = p;
        m->h[m->nh].nlen = (size_t) (colon - p);
        m->h[m->nh].value = v;
        m->h[m->nh].vlen = (size_t) (ve - v);
        m->nh++;
        p = eol + 2;
    }
}

int http_parse_request(const char *buf, size_t len, struct http_msg *m) {
    const char *eol = memmem(buf, len, "\r\n", 2);
    const char *sp1, *sp2, *ver, *q;

    memset(m, 0, sizeof *m);
    if (!eol)
        return -1;
    sp1 = memchr(buf, ' ', (size_t) (eol - buf));
    if (!sp1 || sp1 == buf)
        return -1;
    sp2 = memchr(sp1 + 1, ' ', (size_t) (eol - sp1 - 1));
    if (!sp2 || sp2 == sp1 + 1)
        return -1;
    ver = sp2 + 1;
    if (eol - ver != 8 || memcmp(ver, "HTTP/1.", 7) != 0 || (ver[7] != '0' && ver[7] != '1'))
        return -1;
    for (q = buf; q < sp1; q++)
        if (!is_tchar((unsigned char) *q))
            return -1;
    for (q = sp1 + 1; q < sp2; q++)
        if ((unsigned char) *q <= 0x20 || *q == 0x7f)
            return -1;
    m->method = buf;
    m->method_len = (size_t) (sp1 - buf);
    m->target = sp1 + 1;
    m->target_len = (size_t) (sp2 - sp1 - 1);
    m->minor = ver[7] - '0';
    return parse_header_lines(eol + 2, buf + len, m);
}

int http_parse_response(const char *buf, size_t len, struct http_msg *m) {
    const char *eol = memmem(buf, len, "\r\n", 2);

    memset(m, 0, sizeof *m);
    if (!eol || eol - buf < 12)
        return -1;
    if (memcmp(buf, "HTTP/1.", 7) != 0 || (buf[7] != '0' && buf[7] != '1') || buf[8] != ' ')
        return -1;
    for (int i = 9; i < 12; i++)
        if (buf[i] < '0' || buf[i] > '9')
            return -1;
    m->status = (buf[9] - '0') * 100 + (buf[10] - '0') * 10 + (buf[11] - '0');
    if (m->status < 200 || m->status > 599)
        return -1;
    if (eol - buf > 12) {
        if (buf[12] != ' ')
            return -1;
        m->reason = buf + 13;
        m->reason_len = (size_t) (eol - buf - 13);
        if (!valid_value(m->reason, m->reason_len))
            return -1;
    }
    m->minor = buf[7] - '0';
    return parse_header_lines(eol + 2, buf + len, m);
}

static bool hdr_is(const struct http_header *h, const char *name) {
    size_t n = strlen(name);
    return h->nlen == n && strncasecmp(h->name, name, n) == 0;
}

const struct http_header *http_find(const struct http_msg *m, const char *name) {
    for (size_t i = 0; i < m->nh; i++)
        if (hdr_is(&m->h[i], name))
            return &m->h[i];
    return NULL;
}

bool http_method_is(const struct http_msg *m, const char *name) {
    size_t n = strlen(name);
    return m->method_len == n && memcmp(m->method, name, n) == 0;
}

int http_parse_cl(const struct http_msg *m, bool *present, uint64_t *v) {
    *present = false;
    *v = 0;
    for (size_t i = 0; i < m->nh; i++) {
        uint64_t x = 0;
        const struct http_header *h = &m->h[i];
        if (!hdr_is(h, "content-length"))
            continue;
        if (h->vlen == 0)
            return -1;
        for (size_t j = 0; j < h->vlen; j++) {
            unsigned d = (unsigned char) h->value[j] - '0';
            if (d > 9 || x > (UINT64_MAX - d) / 10)
                return -1;
            x = x * 10 + d;
        }
        if (*present && *v != x)
            return -1;
        *present = true;
        *v = x;
    }
    return 0;
}

static bool is_hop(const struct http_header *h) {
    static const char *const hop[] = {
        "connection", "keep-alive", "proxy-connection", "proxy-authenticate",
        "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade"
    };
    for (size_t i = 0; i < sizeof hop / sizeof *hop; i++)
        if (hdr_is(h, hop[i]))
            return true;
    return false;
}

static int parse_authority(const char *a, size_t n, struct http_url *u) {
    const char *host = a, *port = NULL;
    size_t hl = n, pl = 0;
    bool v6 = false;
    char *w;

    if (n == 0 || memchr(a, '@', n))
        return 400;
    if (a[0] == '[') {
        const char *rb = memchr(a, ']', n);
        if (!rb)
            return 400;
        host = a + 1;
        hl = (size_t) (rb - a - 1);
        v6 = true;
        if (rb + 1 < a + n) {
            if (rb[1] != ':')
                return 400;
            port = rb + 2;
            pl = (size_t) (a + n - port);
        }
    } else {
        const char *c = memchr(a, ':', n);
        if (c) {
            hl = (size_t) (c - a);
            port = c + 1;
            pl = n - hl - 1;
        }
    }
    if (hl == 0 || hl >= sizeof u->host)
        return 400;
    for (size_t i = 0; i < hl; i++) {
        unsigned char c = (unsigned char) host[i];
        if (!(is_alnum(c) || c == '.' || c == '-' || c == '_' || (v6 && (c == ':' || c == '%'))))
            return 400;
        u->host[i] = (char) ((c >= 'A' && c <= 'Z') ? c | 0x20 : c);
    }
    u->host[hl] = 0;
    if (port) {
        unsigned long p = 0;
        if (pl == 0 || pl > 5)
            return 400;
        for (size_t i = 0; i < pl; i++) {
            if (port[i] < '0' || port[i] > '9')
                return 400;
            p = p * 10 + (unsigned long) (port[i] - '0');
        }
        if (p == 0 || p > 65535)
            return 400;
        snprintf(u->port, sizeof u->port, "%lu", p);
    } else {
        strcpy(u->port, "80");
    }
    w = u->hosthdr;
    snprintf(w, sizeof u->hosthdr, v6 ? "[%s]%s%s" : "%s%s%s", u->host, strcmp(u->port, "80") ? ":" : "",
             strcmp(u->port, "80") ? u->port : "");
    return 0;
}

int http_parse_target(const struct http_msg *req, struct http_url *u) {
    const char *t = req->target, *auth, *path;
    size_t n = req->target_len, al, pl;

    memset(u->host, 0, sizeof u->host);
    if (n >= 8 && strncasecmp(t, "https://", 8) == 0)
        return 501;
    if (n >= 7 && strncasecmp(t, "http://", 7) == 0) {
        size_t i = 7;
        while (i < n && t[i] != '/' && t[i] != '?')
            i++;
        auth = t + 7;
        al = i - 7;
        path = t + i;
        pl = n - i;
    } else if (n >= 1 && t[0] == '/') {
        const struct http_header *h = http_find(req, "host");
        if (!h)
            return 400;
        auth = h->value;
        al = h->vlen;
        path = t;
        pl = n;
    } else {
        return 400;
    }
    {
        int rc = parse_authority(auth, al, u);
        if (rc)
            return rc;
    }
    if (pl == 0) {
        strcpy(u->path, "/");
    } else if (path[0] == '?') {
        if (pl + 1 >= sizeof u->path)
            return 400;
        u->path[0] = '/';
        memcpy(u->path + 1, path, pl);
        u->path[pl + 1] = 0;
    } else {
        if (pl >= sizeof u->path)
            return 400;
        memcpy(u->path, path, pl);
        u->path[pl] = 0;
    }
    return 0;
}

const char *http_reason(int code) {
    switch (code) {
        case 200: return "OK";
        case 400: return "Bad Request";
        case 408: return "Request Timeout";
        case 411: return "Length Required";
        case 417: return "Expectation Failed";
        case 500: return "Internal Server Error";
        case 501: return "Not Implemented";
        case 502: return "Bad Gateway";
        case 503: return "Service Unavailable";
        case 504: return "Gateway Timeout";
        default: return "Unknown";
    }
}

size_t http_format_error(char *out, size_t cap, int code, const char *text) {
    char body[512];
    int bl = snprintf(body, sizeof body, "%d %s\n%s\n", code, http_reason(code), text);
    if (bl < 0)
        return 0;
    if ((size_t) bl >= sizeof body)
        bl = (int) sizeof body - 1;
    int hl = snprintf(out, cap,
                      "HTTP/1.0 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\n"
                      "Connection: close\r\n\r\n",
                      code, http_reason(code), bl);
    if (hl < 0 || (size_t) hl >= cap || (size_t) bl > cap - (size_t) hl)
        return 0;
    memcpy(out + hl, body, (size_t) bl);
    return (size_t) hl + (size_t) bl;
}

int http_send_error(int fd, int code, const char *text, int timeout_ms) {
    char out[1024];
    size_t n = http_format_error(out, sizeof out, code, text);
    return n ? net_send_all(fd, out, n, timeout_ms) : NET_ERR;
}

#define CHK(x) do { if ((x) < 0) return -1; } while (0)

int http_build_get_req(struct sbuf *sb, const struct http_msg *req, const struct http_url *u) {
    const struct http_header *ua = http_find(req, "user-agent");

    CHK(sbuf_add(sb, "GET ", 4));
    CHK(sbuf_add(sb, u->path, strlen(u->path)));
    CHK(sbuf_addf(sb, " HTTP/1.0\r\nHost: %s\r\n", u->hosthdr));
    if (ua) {
        CHK(sbuf_add(sb, "User-Agent: ", 12));
        CHK(sbuf_add(sb, ua->value, ua->vlen));
        CHK(sbuf_add(sb, "\r\n", 2));
    }
    static const char end[] = "Accept: */*\r\nConnection: close\r\n\r\n";
    return sbuf_add(sb, end, sizeof end - 1);
}

int http_build_fwd_req(struct sbuf *sb, const struct http_msg *req, const struct http_url *u) {
    CHK(sbuf_add(sb, req->method, req->method_len));
    CHK(sbuf_add(sb, " ", 1));
    CHK(sbuf_add(sb, u->path, strlen(u->path)));
    CHK(sbuf_addf(sb, " HTTP/1.0\r\nHost: %s\r\n", u->hosthdr));
    for (size_t i = 0; i < req->nh; i++) {
        const struct http_header *h = &req->h[i];
        if (is_hop(h) || hdr_is(h, "host") || hdr_is(h, "expect"))
            continue;
        CHK(sbuf_add(sb, h->name, h->nlen));
        CHK(sbuf_add(sb, ": ", 2));
        CHK(sbuf_add(sb, h->value, h->vlen));
        CHK(sbuf_add(sb, "\r\n", 2));
    }
    return sbuf_add(sb, "Connection: close\r\n\r\n", 21);
}

int http_build_resp_head(struct sbuf *sb, const struct http_msg *r) {
    CHK(sbuf_addf(sb, "HTTP/1.0 %d ", r->status));
    if (r->reason_len)
        CHK(sbuf_add(sb, r->reason, r->reason_len));
    else
        CHK(sbuf_add(sb, http_reason(r->status), strlen(http_reason(r->status))));
    CHK(sbuf_add(sb, "\r\n", 2));
    for (size_t i = 0; i < r->nh; i++) {
        const struct http_header *h = &r->h[i];
        if (is_hop(h))
            continue;
        CHK(sbuf_add(sb, h->name, h->nlen));
        CHK(sbuf_add(sb, ": ", 2));
        CHK(sbuf_add(sb, h->value, h->vlen));
        CHK(sbuf_add(sb, "\r\n", 2));
    }
    return sbuf_add(sb, "Connection: close\r\n\r\n", 21);
}
