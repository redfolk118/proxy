#define _GNU_SOURCE
#include "http.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#include "net.h"

void sbuf_init(struct sbuf *buffer) {
    buffer->data = NULL;
    buffer->length = buffer->capacity = 0;
}

void sbuf_free(struct sbuf *buffer) {
    free(buffer->data);
    sbuf_init(buffer);
}

int sbuf_add(struct sbuf *buffer, const char *text, size_t length) {
    if (buffer->length + length + 1 > buffer->capacity) {
        size_t new_capacity = buffer->capacity ? buffer->capacity * 2 : 256;
        char *new_data;
        while (new_capacity < buffer->length + length + 1)
            new_capacity *= 2;
        new_data = realloc(buffer->data, new_capacity);
        if (!new_data)
            return -1;
        buffer->data = new_data;
        buffer->capacity = new_capacity;
    }
    memcpy(buffer->data + buffer->length, text, length);
    buffer->length += length;
    buffer->data[buffer->length] = 0;
    return 0;
}

int sbuf_addf(struct sbuf *buffer, const char *format, ...) {
    char formatted_text[512];
    va_list arguments;
    int formatted_length;

    va_start(arguments, format);
    formatted_length = vsnprintf(formatted_text, sizeof formatted_text, format, arguments);
    va_end(arguments);
    if (formatted_length < 0 || (size_t) formatted_length >= sizeof formatted_text)
        return -1;
    return sbuf_add(buffer, formatted_text, (size_t) formatted_length);
}

static bool is_alnum(unsigned char character) {
    return (character >= '0' && character <= '9') ||
           ((character | 0x20) >= 'a' && (character | 0x20) <= 'z');
}

static bool is_tchar(unsigned char character) {
    if (is_alnum(character))
        return true;
    switch (character) {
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

ssize_t http_find_head_end(const char *buffer, size_t length, size_t from) {
    size_t i = from > 3 ? from - 3 : 0;
    for (; i + 3 < length; i++)
        if (buffer[i] == '\r' && buffer[i + 1] == '\n' && buffer[i + 2] == '\r' && buffer[i + 3] == '\n')
            return (ssize_t) (i + 4);
    return -1;
}

static bool valid_value(const char *value, size_t length) {
    for (size_t i = 0; i < length; i++) {
        unsigned char character = (unsigned char) value[i];
        if ((character < 0x20 && character != '\t') || character == 0x7f)
            return false;
    }
    return true;
}

static int parse_header_lines(const char *line_start, const char *end, struct http_msg *message) {
    message->header_count = 0;
    for (;;) {
        const char *line_end = memmem(line_start, (size_t) (end - line_start), "\r\n", 2);
        const char *colon, *value_start, *value_end, *name_cursor;
        if (!line_end)
            return -1;
        if (line_end == line_start)
            return 0;
        if (message->header_count >= HTTP_MAX_HEADERS)
            return -1;
        colon = memchr(line_start, ':', (size_t) (line_end - line_start));
        if (!colon || colon == line_start)
            return -1;
        for (name_cursor = line_start; name_cursor < colon; name_cursor++)
            if (!is_tchar((unsigned char) *name_cursor))
                return -1;
        value_start = colon + 1;
        value_end = line_end;
        while (value_start < value_end && (*value_start == ' ' || *value_start == '\t'))
            value_start++;
        while (value_end > value_start && (value_end[-1] == ' ' || value_end[-1] == '\t'))
            value_end--;
        if (!valid_value(value_start, (size_t) (value_end - value_start)))
            return -1;
        message->headers[message->header_count].name = line_start;
        message->headers[message->header_count].name_length = (size_t) (colon - line_start);
        message->headers[message->header_count].value = value_start;
        message->headers[message->header_count].value_length = (size_t) (value_end - value_start);
        message->header_count++;
        line_start = line_end + 2;
    }
}

int http_parse_request(const char *buffer, size_t length, struct http_msg *request) {
    const char *line_end = memmem(buffer, length, "\r\n", 2);
    const char *method_end, *target_end, *version, *cursor;

    memset(request, 0, sizeof *request);
    if (!line_end)
        return -1;
    method_end = memchr(buffer, ' ', (size_t) (line_end - buffer));
    if (!method_end || method_end == buffer)
        return -1;
    target_end = memchr(method_end + 1, ' ', (size_t) (line_end - method_end - 1));
    if (!target_end || target_end == method_end + 1)
        return -1;
    version = target_end + 1;
    if (line_end - version != 8 || memcmp(version, "HTTP/1.", 7) != 0 || (version[7] != '0' && version[7] != '1'))
        return -1;
    for (cursor = buffer; cursor < method_end; cursor++)
        if (!is_tchar((unsigned char) *cursor))
            return -1;
    for (cursor = method_end + 1; cursor < target_end; cursor++)
        if ((unsigned char) *cursor <= 0x20 || *cursor == 0x7f)
            return -1;
    request->method = buffer;
    request->method_length = (size_t) (method_end - buffer);
    request->target = method_end + 1;
    request->target_length = (size_t) (target_end - method_end - 1);
    request->minor = version[7] - '0';
    return parse_header_lines(line_end + 2, buffer + length, request);
}

int http_parse_response(const char *buffer, size_t length, struct http_msg *response) {
    const char *line_end = memmem(buffer, length, "\r\n", 2);

    memset(response, 0, sizeof *response);
    if (!line_end || line_end - buffer < 12)
        return -1;
    if (memcmp(buffer, "HTTP/1.", 7) != 0 || (buffer[7] != '0' && buffer[7] != '1') || buffer[8] != ' ')
        return -1;
    for (int i = 9; i < 12; i++)
        if (buffer[i] < '0' || buffer[i] > '9')
            return -1;
    response->status = (buffer[9] - '0') * 100 + (buffer[10] - '0') * 10 + (buffer[11] - '0');
    if (response->status < 200 || response->status > 599)
        return -1;
    if (line_end - buffer > 12) {
        if (buffer[12] != ' ')
            return -1;
        response->reason = buffer + 13;
        response->reason_length = (size_t) (line_end - buffer - 13);
        if (!valid_value(response->reason, response->reason_length))
            return -1;
    }
    response->minor = buffer[7] - '0';
    return parse_header_lines(line_end + 2, buffer + length, response);
}

static bool hdr_is(const struct http_header *header, const char *name) {
    size_t name_length = strlen(name);
    return header->name_length == name_length && strncasecmp(header->name, name, name_length) == 0;
}

const struct http_header *http_find(const struct http_msg *message, const char *name) {
    for (size_t i = 0; i < message->header_count; i++)
        if (hdr_is(&message->headers[i], name))
            return &message->headers[i];
    return NULL;
}

bool http_method_is(const struct http_msg *request, const char *name) {
    size_t name_length = strlen(name);
    return request->method_length == name_length && memcmp(request->method, name, name_length) == 0;
}

int http_parse_cl(const struct http_msg *message, bool *present, uint64_t *content_length) {
    *present = false;
    *content_length = 0;
    for (size_t i = 0; i < message->header_count; i++) {
        uint64_t parsed_length = 0;
        const struct http_header *header = &message->headers[i];
        if (!hdr_is(header, "content-length"))
            continue;
        if (header->value_length == 0)
            return -1;
        for (size_t j = 0; j < header->value_length; j++) {
            unsigned digit = (unsigned char) header->value[j] - '0';
            if (digit > 9 || parsed_length > (UINT64_MAX - digit) / 10)
                return -1;
            parsed_length = parsed_length * 10 + digit;
        }
        if (*present && *content_length != parsed_length)
            return -1;
        *present = true;
        *content_length = parsed_length;
    }
    return 0;
}

static bool is_hop(const struct http_header *header) {
    static const char *const hop_headers[] = {
        "connection", "keep-alive", "proxy-connection", "proxy-authenticate",
        "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade"
    };
    for (size_t i = 0; i < sizeof hop_headers / sizeof *hop_headers; i++)
        if (hdr_is(header, hop_headers[i]))
            return true;
    return false;
}

static int parse_authority(const char *authority, size_t authority_length, struct http_url *url) {
    const char *host = authority, *port = NULL;
    size_t host_length = authority_length, port_length = 0;
    bool is_ipv6 = false;
    char *host_header;

    if (authority_length == 0 || memchr(authority, '@', authority_length))
        return 400;
    if (authority[0] == '[') {
        const char *closing_bracket = memchr(authority, ']', authority_length);
        if (!closing_bracket)
            return 400;
        host = authority + 1;
        host_length = (size_t) (closing_bracket - authority - 1);
        is_ipv6 = true;
        if (closing_bracket + 1 < authority + authority_length) {
            if (closing_bracket[1] != ':')
                return 400;
            port = closing_bracket + 2;
            port_length = (size_t) (authority + authority_length - port);
        }
    } else {
        const char *colon = memchr(authority, ':', authority_length);
        if (colon) {
            host_length = (size_t) (colon - authority);
            port = colon + 1;
            port_length = authority_length - host_length - 1;
        }
    }
    if (host_length == 0 || host_length >= sizeof url->host)
        return 400;
    for (size_t i = 0; i < host_length; i++) {
        unsigned char character = (unsigned char) host[i];
        if (!(is_alnum(character) || character == '.' || character == '-' || character == '_' ||
              (is_ipv6 && (character == ':' || character == '%'))))
            return 400;
        url->host[i] = (char) ((character >= 'A' && character <= 'Z') ? character | 0x20 : character);
    }
    url->host[host_length] = 0;
    if (port) {
        unsigned long port_number = 0;
        if (port_length == 0 || port_length > 5)
            return 400;
        for (size_t i = 0; i < port_length; i++) {
            if (port[i] < '0' || port[i] > '9')
                return 400;
            port_number = port_number * 10 + (unsigned long) (port[i] - '0');
        }
        if (port_number == 0 || port_number > 65535)
            return 400;
        snprintf(url->port, sizeof url->port, "%lu", port_number);
    } else {
        strcpy(url->port, "80");
    }
    host_header = url->host_header;
    snprintf(host_header, sizeof url->host_header, is_ipv6 ? "[%s]%s%s" : "%s%s%s",
             url->host, strcmp(url->port, "80") ? ":" : "",
             strcmp(url->port, "80") ? url->port : "");
    return 0;
}

int http_parse_target(const struct http_msg *request, struct http_url *url) {
    const char *target = request->target, *authority, *path;
    size_t target_length = request->target_length, authority_length, path_length;

    memset(url->host, 0, sizeof url->host);
    if (target_length >= 8 && strncasecmp(target, "https://", 8) == 0)
        return 501;
    if (target_length >= 7 && strncasecmp(target, "http://", 7) == 0) {
        size_t i = 7;
        while (i < target_length && target[i] != '/' && target[i] != '?')
            i++;
        authority = target + 7;
        authority_length = i - 7;
        path = target + i;
        path_length = target_length - i;
    } else if (target_length >= 1 && target[0] == '/') {
        const struct http_header *host_header = http_find(request, "host");
        if (!host_header)
            return 400;
        authority = host_header->value;
        authority_length = host_header->value_length;
        path = target;
        path_length = target_length;
    } else {
        return 400;
    }
    {
        int status = parse_authority(authority, authority_length, url);
        if (status)
            return status;
    }
    if (path_length == 0) {
        strcpy(url->path, "/");
    } else if (path[0] == '?') {
        if (path_length + 1 >= sizeof url->path)
            return 400;
        url->path[0] = '/';
        memcpy(url->path + 1, path, path_length);
        url->path[path_length + 1] = 0;
    } else {
        if (path_length >= sizeof url->path)
            return 400;
        memcpy(url->path, path, path_length);
        url->path[path_length] = 0;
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

size_t http_format_error(char *response, size_t capacity, int code, const char *text) {
    char body[512];
    int body_length = snprintf(body, sizeof body, "%d %s\n%s\n", code, http_reason(code), text);
    if (body_length < 0)
        return 0;
    if ((size_t) body_length >= sizeof body)
        body_length = (int) sizeof body - 1;
    int header_length = snprintf(response, capacity,
                                 "HTTP/1.0 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\n"
                                 "Connection: close\r\n\r\n",
                                 code, http_reason(code), body_length);
    if (header_length < 0 || (size_t) header_length >= capacity || (size_t) body_length > capacity - (size_t)
        header_length)
        return 0;
    memcpy(response + header_length, body, (size_t) body_length);
    return (size_t) header_length + (size_t) body_length;
}

int http_send_error(int fd, int code, const char *text, int timeout_ms) {
    char response[1024];
    size_t response_length = http_format_error(response, sizeof response, code, text);
    return response_length ? net_send_all(fd, response, response_length, timeout_ms) : NET_ERR;
}

#define CHK(x) do { if ((x) < 0) return -1; } while (0)

int http_build_get_req(struct sbuf *buffer, const struct http_msg *request, const struct http_url *url) {
    const struct http_header *user_agent = http_find(request, "user-agent");

    CHK(sbuf_add(buffer, "GET ", 4));
    CHK(sbuf_add(buffer, url->path, strlen(url->path)));
    CHK(sbuf_addf(buffer, " HTTP/1.0\r\nHost: %s\r\n", url->host_header));
    if (user_agent) {
        CHK(sbuf_add(buffer, "User-Agent: ", 12));
        CHK(sbuf_add(buffer, user_agent->value, user_agent->value_length));
        CHK(sbuf_add(buffer, "\r\n", 2));
    }
    static const char final_headers[] = "Accept: */*\r\nConnection: close\r\n\r\n";
    return sbuf_add(buffer, final_headers, sizeof final_headers - 1);
}

int http_build_fwd_req(struct sbuf *buffer, const struct http_msg *request, const struct http_url *url) {
    CHK(sbuf_add(buffer, request->method, request->method_length));
    CHK(sbuf_add(buffer, " ", 1));
    CHK(sbuf_add(buffer, url->path, strlen(url->path)));
    CHK(sbuf_addf(buffer, " HTTP/1.0\r\nHost: %s\r\n", url->host_header));
    for (size_t i = 0; i < request->header_count; i++) {
        const struct http_header *header = &request->headers[i];
        if (is_hop(header) || hdr_is(header, "host") || hdr_is(header, "expect"))
            continue;
        CHK(sbuf_add(buffer, header->name, header->name_length));
        CHK(sbuf_add(buffer, ": ", 2));
        CHK(sbuf_add(buffer, header->value, header->value_length));
        CHK(sbuf_add(buffer, "\r\n", 2));
    }
    return sbuf_add(buffer, "Connection: close\r\n\r\n", 21);
}

int http_build_resp_head(struct sbuf *buffer, const struct http_msg *response) {
    CHK(sbuf_addf(buffer, "HTTP/1.0 %d ", response->status));
    if (response->reason_length)
        CHK(sbuf_add(buffer, response->reason, response->reason_length));
    else
        CHK(sbuf_add(buffer, http_reason(response->status), strlen(http_reason(response->status))));
    CHK(sbuf_add(buffer, "\r\n", 2));
    for (size_t i = 0; i < response->header_count; i++) {
        const struct http_header *header = &response->headers[i];
        if (is_hop(header))
            continue;
        CHK(sbuf_add(buffer, header->name, header->name_length));
        CHK(sbuf_add(buffer, ": ", 2));
        CHK(sbuf_add(buffer, header->value, header->value_length));
        CHK(sbuf_add(buffer, "\r\n", 2));
    }
    return sbuf_add(buffer, "Connection: close\r\n\r\n", 21);
}
