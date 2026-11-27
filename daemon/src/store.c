#include "store.h"

#include <ctype.h>
#include <stdlib.h>
#include <string.h>

#include "proto.h"
#include "xfer.h"

struct state st = {1, 1, 0, 0, 1};

static item_t *items;

typedef struct name_ent {
    char *name;
    item_t **v;
    int n, cap;
    UT_hash_handle hh;
} name_ent_t;
static name_ent_t *names;

static uint64_t item_key(char origin, uint64_t seq) { return ((uint64_t)(uint8_t)origin << 56) | seq; }

item_t *store_find(char origin, uint64_t seq) {
    uint64_t k = item_key(origin, seq);
    item_t *it;
    HASH_FIND(hh, items, &k, sizeof k, it);
    return it;
}

static void name_add(item_t *it) {
    if (!it->name || !*it->name) return;
    name_ent_t *e;
    HASH_FIND_STR(names, it->name, e);
    if (!e) {
        e = xcalloc(1, sizeof *e);
        e->name = xstrdup(it->name);
        HASH_ADD_KEYPTR(hh, names, e->name, strlen(e->name), e);
    }
    if (e->n == e->cap) {
        e->cap = e->cap ? e->cap * 2 : 2;
        e->v = xrealloc(e->v, (size_t)e->cap * sizeof *e->v);
    }
    e->v[e->n++] = it;
}

static void store_insert(item_t *it) {
    it->key = item_key(it->origin, it->seq);
    HASH_ADD(hh, items, key, sizeof(uint64_t), it);
    name_add(it);
}

void item_free(item_t *it) {
    if (!it) return;
    free(it->name);
    free(it->data);
    free(it->path);
    free(it);
}

void item_encode(buf_t *b, const item_t *it) {
    buf_u8(b, (uint8_t)it->origin);
    buf_u64(b, it->seq);
    buf_u64(b, it->put_opseq);
    buf_str(b, it->name);
    buf_u8(b, it->type);
    buf_i64(b, it->created_ns);
    if (it->type == IT_STRING) {
        buf_bytes(b, it->data, it->data_len);
    } else if (it->type == IT_FILE) {
        buf_str(b, it->path);
        buf_u64(b, it->size);
        buf_i64(b, it->mtime_ns);
        buf_u64(b, it->inode);
    }
}

item_t *item_decode(rd_t *r) {
    item_t *it = xcalloc(1, sizeof *it);
    it->origin = (char)rd_u8(r);
    it->seq = rd_u64(r);
    it->put_opseq = rd_u64(r);
    it->name = rd_strdup(r);
    it->type = rd_u8(r);
    it->created_ns = rd_i64(r);
    if (it->type == IT_STRING) {
        uint32_t n;
        const uint8_t *p = rd_bytes(r, &n);
        it->data = xmalloc(n ? n : 1);
        if (p) memcpy(it->data, p, n);
        it->data_len = n;
    } else if (it->type == IT_FILE) {
        it->path = rd_strdup(r);
        it->size = rd_u64(r);
        it->mtime_ns = rd_i64(r);
        it->inode = rd_u64(r);
    }
    if (r->err) {
        item_free(it);
        return NULL;
    }
    return it;
}

void rm_encode(buf_t *b, char author, uint64_t opseq, char origin, uint64_t seq) {
    buf_u8(b, (uint8_t)author);
    buf_u64(b, opseq);
    buf_u8(b, (uint8_t)origin);
    buf_u64(b, seq);
}

static int parse_id(const char *s, char *origin, uint64_t *seq) {
    if (!s[0] || !islower((unsigned char)s[0]) || !s[1]) return 0;
    for (const char *p = s + 1; *p; p++)
        if (!isdigit((unsigned char)*p)) return 0;
    *origin = s[0];
    *seq = strtoull(s + 1, NULL, 10);
    return *seq > 0;
}

item_t *store_resolve(const char *ref, char *err, size_t errlen) {
    char o;
    uint64_t s;
    if (parse_id(ref, &o, &s)) {
        item_t *it = store_find(o, s);
        if (it && !it->removed && !it->placeholder) return it;
        if (it && it->removed) {
            snprintf(err, errlen, "item %s was removed", ref);
            return NULL;
        }
    }
    name_ent_t *e;
    HASH_FIND_STR(names, ref, e);
    item_t *found = NULL;
    int live = 0;
    char ids[512] = "";
    if (e) {
        for (int i = 0; i < e->n; i++) {
            item_t *it = e->v[i];
            if (it->removed) continue;
            live++;
            found = it;
            char id[32];
            format_id(id, sizeof id, it->origin, it->seq);
            if (strlen(ids) + strlen(id) + 3 < sizeof ids) {
                if (*ids) strcat(ids, ", ");
                strcat(ids, id);
            }
        }
    }
    if (live == 1) return found;
    if (live > 1)
        snprintf(err, errlen, "ambiguous name '%s' is used by %s; paste by ID instead", ref, ids);
    else
        snprintf(err, errlen, "unknown item '%s'", ref);
    return NULL;
}

const char *item_state(const item_t *it) {
    if (it->origin == cfg.node) return it->put_opseq <= st.peer_acked ? "synced" : "local";
    return it->type == IT_FILE ? "remote" : "synced";
}

uint64_t store_max_seq(char origin) {
    uint64_t m = 0;
    for (item_t *it = items; it; it = it->hh.next)
        if (it->origin == origin && !it->placeholder && it->seq > m) m = it->seq;
    return m;
}

size_t store_count(int live_only) {
    size_t n = 0;
    for (item_t *it = items; it; it = it->hh.next)
        if (!live_only || (!it->removed && !it->placeholder)) n++;
    return n;
}

static void bump(uint64_t *v, uint64_t x) {
    if (x > *v) *v = x;
}

void apply_record(uint8_t type, const uint8_t *p, size_t n, int live) {
    rd_t r = rd_make(p, n);
    switch (type) {
    case WAL_ITEM_PUT: {
        item_t *it = item_decode(&r);
        if (!it) { logmsg("bad ITEM_PUT payload"); return; }
        if (it->origin == cfg.node) {
            bump(&st.next_item_seq, it->seq + 1);
            bump(&st.next_op_seq, it->put_opseq + 1);
        } else {
            bump(&st.recv_upto, it->put_opseq);
        }
        item_t *old = store_find(it->origin, it->seq);
        if (old && !old->placeholder) { item_free(it); return; } /* idempotent */
        if (old) { /* tombstone came first: the item is born removed */
            it->removed = 1;
            it->rm_opseq = old->rm_opseq;
            HASH_DEL(items, old);
            item_free(old);
        }
        store_insert(it);
        break;
    }
    case WAL_ITEM_RM: {
        char author = (char)rd_u8(&r);
        uint64_t opseq = rd_u64(&r);
        char o = (char)rd_u8(&r);
        uint64_t s = rd_u64(&r);
        if (r.err) return;
        if (author == cfg.node) bump(&st.next_op_seq, opseq + 1);
        else bump(&st.recv_upto, opseq);
        item_t *it = store_find(o, s);
        if (!it) {
            it = xcalloc(1, sizeof *it);
            it->origin = o;
            it->seq = s;
            it->name = xstrdup("");
            it->placeholder = 1;
            store_insert(it);
        }
        it->removed = 1;
        if (author == cfg.node) it->rm_opseq = opseq;
        if (live) xfer_item_removed(it);
        break;
    }
    case WAL_PEER_ACK:
        bump(&st.peer_acked, rd_u64(&r));
        break;
    case WAL_XFER_BEGIN:
    case WAL_XFER_PROGRESS:
    case WAL_XFER_COMMIT:
    case WAL_XFER_ABORT:
        xfer_apply(type, &r, live);
        break;
    default:
        logmsg("unknown WAL record type %u ignored", type);
    }
}

void store_encode_put_op(buf_t *b, const item_t *it) {
    buf_u8(b, WAL_ITEM_PUT);
    item_encode(b, it);
}

void store_encode_rm_op(buf_t *b, const item_t *it) {
    buf_u8(b, WAL_ITEM_RM);
    rm_encode(b, cfg.node, it->rm_opseq, it->origin, it->seq);
}

typedef struct {
    uint64_t opseq;
    item_t *it;
    int rm;
} opref_t;

static int cmp_op(const void *a, const void *b) {
    const opref_t *x = a, *y = b;
    return x->opseq < y->opseq ? -1 : x->opseq > y->opseq;
}

uint64_t store_ship_ops(uint64_t after, op_sink sink) {
    size_t cap = 64, n = 0;
    opref_t *v = xmalloc(cap * sizeof *v);
    for (item_t *it = items; it; it = it->hh.next) {
        int put = it->origin == cfg.node && !it->placeholder && it->put_opseq > after;
        int rm = it->rm_opseq > after;
        for (int k = 0; k < 2; k++) {
            if (!(k == 0 ? put : rm)) continue;
            if (n == cap) v = xrealloc(v, (cap *= 2) * sizeof *v);
            v[n++] = (opref_t){k == 0 ? it->put_opseq : it->rm_opseq, it, k};
        }
    }
    qsort(v, n, sizeof *v, cmp_op);
    uint64_t max = after;
    buf_t b = {0};
    for (size_t i = 0; i < n; i++) {
        b.len = 0;
        if (v[i].rm) store_encode_rm_op(&b, v[i].it);
        else store_encode_put_op(&b, v[i].it);
        sink(v[i].opseq, b.p, b.len);
        max = v[i].opseq;
    }
    buf_free(&b);
    free(v);
    return max;
}

static int cmp_list(const void *a, const void *b) {
    const item_t *x = *(item_t *const *)a, *y = *(item_t *const *)b;
    if (x->created_ns != y->created_ns) return x->created_ns < y->created_ns ? -1 : 1;
    if (x->origin != y->origin) return x->origin < y->origin ? -1 : 1;
    return x->seq < y->seq ? -1 : x->seq > y->seq;
}

void store_list(buf_t *out) {
    size_t n = store_count(1), k = 0;
    item_t **v = xmalloc((n ? n : 1) * sizeof *v);
    for (item_t *it = items; it; it = it->hh.next)
        if (!it->removed && !it->placeholder) v[k++] = it;
    qsort(v, n, sizeof *v, cmp_list);
    buf_u32(out, (uint32_t)n);
    for (size_t i = 0; i < n; i++) {
        item_t *it = v[i];
        char id[32];
        format_id(id, sizeof id, it->origin, it->seq);
        buf_str(out, id);
        buf_str(out, it->name);
        buf_u8(out, it->type);
        buf_u8(out, (uint8_t)it->origin);
        buf_u64(out, it->type == IT_STRING ? it->data_len : it->size);
        buf_str(out, item_state(it));
        buf_i64(out, it->created_ns);
        buf_str(out, it->type == IT_FILE ? it->path : "");
    }
    free(v);
}

/* A removed item may leave the snapshot only once the peer can no longer
 * re-send it and has acked every tombstone I wrote for it. */
static int droppable(const item_t *it) {
    if (!it->removed || it->placeholder) return 0;
    if (it->origin == cfg.node && it->put_opseq > st.peer_acked) return 0;
    if (it->rm_opseq && it->rm_opseq > st.peer_acked) return 0;
    return 1;
}

void store_snapshot_encode(buf_t *b) {
    buf_u64(b, st.next_item_seq);
    buf_u64(b, st.next_op_seq);
    buf_u64(b, st.peer_acked);
    buf_u64(b, st.recv_upto);
    buf_u64(b, st.next_job);
    uint32_t n = 0;
    for (item_t *it = items; it; it = it->hh.next)
        if (!droppable(it)) n++;
    buf_u32(b, n);
    for (item_t *it = items; it; it = it->hh.next) {
        if (droppable(it)) continue;
        item_encode(b, it);
        buf_u8(b, it->removed);
        buf_u8(b, it->placeholder);
        buf_u64(b, it->rm_opseq);
    }
}

int store_snapshot_load(rd_t *r) {
    st.next_item_seq = rd_u64(r);
    st.next_op_seq = rd_u64(r);
    st.peer_acked = rd_u64(r);
    st.recv_upto = rd_u64(r);
    st.next_job = rd_u64(r);
    uint32_t n = rd_u32(r);
    for (uint32_t i = 0; i < n && !r->err; i++) {
        item_t *it = item_decode(r);
        if (!it) return -1;
        it->removed = rd_u8(r);
        it->placeholder = rd_u8(r);
        it->rm_opseq = rd_u64(r);
        store_insert(it);
    }
    return r->err ? -1 : (int)n;
}
