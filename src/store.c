#define _GNU_SOURCE
#include "store.h"

#include <errno.h>
#include <limits.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>

#define INITIAL_CAP 1024
#define LOAD_FACTOR_NUM 3 /* resize when count * 4 > cap * 3 */
#define LOAD_FACTOR_DEN 4

long long now_ms(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (long long)tv.tv_sec * 1000 + tv.tv_usec / 1000;
}

static unsigned long hash_key(const char *key) {
    /* djb2 */
    unsigned long h = 5381;
    int c;
    while ((c = (unsigned char)*key++))
        h = ((h << 5) + h) + (unsigned long)c;
    return h;
}

static int entry_expired(const Entry *e) {
    return e->expire_at != -1 && now_ms() >= e->expire_at;
}

/* Forward declarations: the lazy field-expiry purge below runs from
   store_find, which sits above the definitions of both. */
static void entry_touch(Store *s, Entry *e);
static void entry_access(Store *s, Entry *e);
static int entry_purge_expired_fields(Store *s, Entry *e, Entry **pp);
static void stream_free(Stream *st);
static Stream *stream_new(void);
static long long stream_trim_front(Stream *st, long long maxlen);
static long long stream_trim_front_mode(Stream *st, long long maxlen,
                                        int ref_mode);

Store *store_new(void) {
    Store *s = calloc(1, sizeof(Store));
    if (!s) return NULL;
    s->cap = INITIAL_CAP;
    s->buckets = calloc(s->cap, sizeof(Entry *));
    if (!s->buckets) {
        free(s);
        return NULL;
    }
    return s;
}

static void list_free(List *l) {
    if (!l) return;
    for (size_t i = 0; i < l->len; i++)
        free(l->items[(l->head + i) % l->cap]);
    free(l->items);
    free(l);
}

static void sdict_free(struct sdict *d);

static void set_free(Set *st) {
    if (!st) return;
    for (size_t i = 0; i < st->len; i++)
        free(st->members[i]);
    free(st->members);
    sdict_free(st->dict);
    free(st);
}

/* ---------- hash field dict ---------- */

/* A hash value keeps its fields in insertion order (the parallel
   arrays) and a hash table from field to its index in those arrays,
   so field lookup is O(1) instead of a linear scan. The dict
   entries borrow the field strings owned by the arrays, so freeing
   the dict frees only the entries, never the strings. Deleting a
   field memmoves the tail of the arrays (preserving insertion
   order) and re-indexes the fields that moved, so HDEL stays O(n).
   Modelled on the zdict the sorted set uses, but keyed by field
   with an index as the value instead of a skip-list node. */

#define HDICT_INIT_CAP 16

typedef struct hdictEntry {
    char *field; /* borrowed from the Hash arrays, not owned */
    size_t index;
    struct hdictEntry *next;
} hdictEntry;

typedef struct hdict {
    hdictEntry **buckets;
    size_t cap;
    size_t count;
} hdict;

static hdict *hdict_new(void) {
    hdict *d = calloc(1, sizeof(hdict));
    if (!d) return NULL;
    d->cap = HDICT_INIT_CAP;
    d->buckets = calloc(d->cap, sizeof(hdictEntry *));
    if (!d->buckets) {
        free(d);
        return NULL;
    }
    return d;
}

static void hdict_free(hdict *d) {
    if (!d) return;
    for (size_t i = 0; i < d->cap; i++) {
        hdictEntry *en = d->buckets[i];
        while (en) {
            hdictEntry *next = en->next;
            free(en);
            en = next;
        }
    }
    free(d->buckets);
    free(d);
}

/* Index of field in the hash's arrays, or -1 when absent. */
static long long hdict_find(hdict *d, const char *field) {
    size_t idx = hash_key(field) % d->cap;
    for (hdictEntry *en = d->buckets[idx]; en; en = en->next)
        if (strcmp(en->field, field) == 0) return (long long)en->index;
    return -1;
}

static int hdict_grow(hdict *d) {
    size_t ncap = d->cap * 2;
    hdictEntry **nb = calloc(ncap, sizeof(hdictEntry *));
    if (!nb) return 0;
    for (size_t i = 0; i < d->cap; i++) {
        hdictEntry *en = d->buckets[i];
        while (en) {
            hdictEntry *next = en->next;
            size_t idx = hash_key(en->field) % ncap;
            en->next = nb[idx];
            nb[idx] = en;
            en = next;
        }
    }
    free(d->buckets);
    d->buckets = nb;
    d->cap = ncap;
    return 1;
}

/* Point the field's dict entry at index, adding the entry when the
   field is new. Returns 0 on OOM; re-indexing an existing field
   cannot fail, it only updates the stored index. */
static int hdict_set(hdict *d, char *field, size_t index) {
    size_t idx = hash_key(field) % d->cap;
    for (hdictEntry *en = d->buckets[idx]; en; en = en->next)
        if (strcmp(en->field, field) == 0) {
            en->index = index;
            return 1;
        }
    if (d->count + 1 > d->cap * 3 / 4 && !hdict_grow(d)) return 0;
    idx = hash_key(field) % d->cap;
    hdictEntry *en = malloc(sizeof(hdictEntry));
    if (!en) return 0;
    en->field = field;
    en->index = index;
    en->next = d->buckets[idx];
    d->buckets[idx] = en;
    d->count++;
    return 1;
}

static void hdict_remove(hdict *d, const char *field) {
    size_t idx = hash_key(field) % d->cap;
    hdictEntry **pp = &d->buckets[idx];
    while (*pp) {
        if (strcmp((*pp)->field, field) == 0) {
            hdictEntry *dead = *pp;
            *pp = dead->next;
            free(dead);
            d->count--;
            return;
        }
        pp = &(*pp)->next;
    }
}

/* ---------- set member dict ---------- */

/* A set value keeps its members in an unordered array and a hash
   table from member to its index in that array, so membership is
   O(1) instead of a linear scan. The dict entries borrow the member
   strings owned by the array, so freeing the dict frees only the
   entries, never the strings. Removing a member swaps the last
   member into the hole (the array is unordered) and re-indexes the
   member that moved, so SREM stays correct. Modelled on the hdict
   the hash type uses, but keyed by member. */

#define SDICT_INIT_CAP 16

typedef struct sdictEntry {
    char *member; /* borrowed from the Set array, not owned */
    size_t index;
    struct sdictEntry *next;
} sdictEntry;

typedef struct sdict {
    sdictEntry **buckets;
    size_t cap;
    size_t count;
} sdict;

static sdict *sdict_new(void) {
    sdict *d = calloc(1, sizeof(sdict));
    if (!d) return NULL;
    d->cap = SDICT_INIT_CAP;
    d->buckets = calloc(d->cap, sizeof(sdictEntry *));
    if (!d->buckets) {
        free(d);
        return NULL;
    }
    return d;
}

static void sdict_free(sdict *d) {
    if (!d) return;
    for (size_t i = 0; i < d->cap; i++) {
        sdictEntry *en = d->buckets[i];
        while (en) {
            sdictEntry *next = en->next;
            free(en);
            en = next;
        }
    }
    free(d->buckets);
    free(d);
}

/* Index of member in the set's array, or -1 when absent. */
static long long sdict_find(sdict *d, const char *member) {
    size_t idx = hash_key(member) % d->cap;
    for (sdictEntry *en = d->buckets[idx]; en; en = en->next)
        if (strcmp(en->member, member) == 0) return (long long)en->index;
    return -1;
}

static int sdict_grow(sdict *d) {
    size_t ncap = d->cap * 2;
    sdictEntry **nb = calloc(ncap, sizeof(sdictEntry *));
    if (!nb) return 0;
    for (size_t i = 0; i < d->cap; i++) {
        sdictEntry *en = d->buckets[i];
        while (en) {
            sdictEntry *next = en->next;
            size_t idx = hash_key(en->member) % ncap;
            en->next = nb[idx];
            nb[idx] = en;
            en = next;
        }
    }
    free(d->buckets);
    d->buckets = nb;
    d->cap = ncap;
    return 1;
}

/* Point the member's dict entry at index, adding the entry when the
   member is new. Returns 0 on OOM; re-indexing an existing member
   cannot fail, it only updates the stored index. */
static int sdict_set(sdict *d, char *member, size_t index) {
    size_t idx = hash_key(member) % d->cap;
    for (sdictEntry *en = d->buckets[idx]; en; en = en->next)
        if (strcmp(en->member, member) == 0) {
            en->index = index;
            return 1;
        }
    if (d->count + 1 > d->cap * 3 / 4 && !sdict_grow(d)) return 0;
    idx = hash_key(member) % d->cap;
    sdictEntry *en = malloc(sizeof(sdictEntry));
    if (!en) return 0;
    en->member = member;
    en->index = index;
    en->next = d->buckets[idx];
    d->buckets[idx] = en;
    d->count++;
    return 1;
}

static void sdict_remove(sdict *d, const char *member) {
    size_t idx = hash_key(member) % d->cap;
    sdictEntry **pp = &d->buckets[idx];
    while (*pp) {
        if (strcmp((*pp)->member, member) == 0) {
            sdictEntry *dead = *pp;
            *pp = dead->next;
            free(dead);
            d->count--;
            return;
        }
        pp = &(*pp)->next;
    }
}

static void hash_free(Hash *h) {
    if (!h) return;
    for (size_t i = 0; i < h->len; i++) {
        free(h->fields[i]);
        free(h->values[i]);
    }
    free(h->fields);
    free(h->values);
    free(h->field_expire);
    hdict_free(h->dict);
    free(h);
}

/* ---------- sorted sets: skip list + member dict ---------- */

/* A skip list orders the set by (score, member) — score ascending,
   then member lexicographically, as in Redis — so insert, delete,
   rank and range-by-index are O(log n). A hash table maps each
   member to its skip-list node, so member lookup is O(1). The old
   sorted array did all of these with linear scans and memmoves. */

#define ZSL_MAXLEVEL 32
#define ZSL_P 0.25

typedef struct zslLevel {
    struct zslNode *forward;
    unsigned long span;
} zslLevel;

typedef struct zslNode {
    char *member; /* owned by the node */
    double score;
    struct zslNode *backward;
    int nlevel; /* levels allocated in level[] below, kept so
                   MEMORY USAGE can account the node's real size
                   instead of guessing its random height */
    zslLevel level[]; /* sized to the node's level */
} zslNode;

typedef struct zsl {
    zslNode *header;
    zslNode *tail;
    unsigned long length;
    int level;
} zsl;

typedef struct zdictEntry {
    zslNode *node; /* the key is node->member */
    struct zdictEntry *next;
} zdictEntry;

typedef struct zdict {
    zdictEntry **buckets;
    size_t cap;
    size_t count;
} zdict;

/* Ordering: score ascending, then member lexicographically. */
static int zset_cmp(double s1, const char *m1, double s2, const char *m2) {
    if (s1 < s2) return -1;
    if (s1 > s2) return 1;
    return strcmp(m1, m2);
}

static int zsl_random_level(void) {
    int level = 1;
    while ((double)rand() / (double)RAND_MAX < ZSL_P &&
           level < ZSL_MAXLEVEL)
        level++;
    return level;
}

static zslNode *zsl_create_node(int level, double score,
                                const char *member) {
    zslNode *n = malloc(sizeof(*n) + (size_t)level * sizeof(zslLevel));
    if (!n) return NULL;
    n->member = strdup(member);
    if (!n->member) {
        free(n);
        return NULL;
    }
    n->score = score;
    n->backward = NULL;
    n->nlevel = level;
    return n;
}

static zsl *zsl_create(void) {
    zsl *sl = malloc(sizeof(*sl));
    if (!sl) return NULL;
    sl->level = 1;
    sl->length = 0;
    sl->header = zsl_create_node(ZSL_MAXLEVEL, 0, "");
    if (!sl->header) {
        free(sl);
        return NULL;
    }
    for (int i = 0; i < ZSL_MAXLEVEL; i++) {
        sl->header->level[i].forward = NULL;
        sl->header->level[i].span = 0;
    }
    sl->header->backward = NULL;
    sl->tail = NULL;
    return sl;
}

static void zsl_free(zsl *sl) {
    if (!sl) return;
    zslNode *n = sl->header->level[0].forward;
    free(sl->header->member);
    free(sl->header);
    while (n) {
        zslNode *next = n->level[0].forward;
        free(n->member);
        free(n);
        n = next;
    }
    free(sl);
}

/* Insert a new node. The (score, member) pair must not already be
   in the list. Returns the node, or NULL on OOM. */
static zslNode *zsl_insert(zsl *sl, double score, const char *member) {
    zslNode *update[ZSL_MAXLEVEL];
    unsigned long rank[ZSL_MAXLEVEL];
    zslNode *x = sl->header;
    for (int i = sl->level - 1; i >= 0; i--) {
        rank[i] = i == sl->level - 1 ? 0 : rank[i + 1];
        while (x->level[i].forward &&
               zset_cmp(x->level[i].forward->score,
                        x->level[i].forward->member, score, member) < 0) {
            rank[i] += x->level[i].span;
            x = x->level[i].forward;
        }
        update[i] = x;
    }
    int level = zsl_random_level();
    if (level > sl->level) {
        for (int i = sl->level; i < level; i++) {
            rank[i] = 0;
            update[i] = sl->header;
            sl->header->level[i].span = sl->length;
        }
        sl->level = level;
    }
    zslNode *n = zsl_create_node(level, score, member);
    if (!n) return NULL;
    for (int i = 0; i < level; i++) {
        n->level[i].forward = update[i]->level[i].forward;
        update[i]->level[i].forward = n;
        n->level[i].span = update[i]->level[i].span - (rank[0] - rank[i]);
        update[i]->level[i].span = (rank[0] - rank[i]) + 1;
    }
    for (int i = level; i < sl->level; i++)
        update[i]->level[i].span++;
    n->backward = update[0] == sl->header ? NULL : update[0];
    if (n->level[0].forward)
        n->level[0].forward->backward = n;
    else
        sl->tail = n;
    sl->length++;
    return n;
}

/* Unlink the node for (score, member) and return it detached — the
   caller frees the node and its member string — or NULL when the
   pair is not in the list. */
static zslNode *zsl_delete(zsl *sl, double score, const char *member) {
    zslNode *update[ZSL_MAXLEVEL];
    zslNode *x = sl->header;
    for (int i = sl->level - 1; i >= 0; i--) {
        while (x->level[i].forward &&
               zset_cmp(x->level[i].forward->score,
                        x->level[i].forward->member, score, member) < 0)
            x = x->level[i].forward;
        update[i] = x;
    }
    x = x->level[0].forward;
    if (!x || x->score != score || strcmp(x->member, member) != 0)
        return NULL;
    for (int i = 0; i < sl->level; i++) {
        if (update[i]->level[i].forward == x) {
            update[i]->level[i].span += x->level[i].span - 1;
            update[i]->level[i].forward = x->level[i].forward;
        } else {
            update[i]->level[i].span -= 1;
        }
    }
    if (x->level[0].forward)
        x->level[0].forward->backward = x->backward;
    else
        sl->tail = x->backward;
    while (sl->level > 1 &&
           sl->header->level[sl->level - 1].forward == NULL)
        sl->level--;
    sl->length--;
    return x;
}

/* 1-based rank of (score, member), or 0 when it is not in the list. */
static unsigned long zsl_get_rank(zsl *sl, double score,
                                  const char *member) {
    unsigned long rank = 0;
    zslNode *x = sl->header;
    for (int i = sl->level - 1; i >= 0; i--) {
        while (x->level[i].forward &&
               zset_cmp(x->level[i].forward->score,
                        x->level[i].forward->member, score, member) <= 0) {
            rank += x->level[i].span;
            x = x->level[i].forward;
        }
        /* The header's member is "" with score 0, so it must not
           match a real member of the same name and score. */
        if (x != sl->header && x->score == score &&
            strcmp(x->member, member) == 0)
            return rank;
    }
    return 0;
}

/* The node at 1-based rank, or NULL when rank is out of range. */
static zslNode *zsl_get_by_rank(zsl *sl, unsigned long rank) {
    if (rank == 0 || rank > sl->length) return NULL;
    unsigned long traversed = 0;
    zslNode *x = sl->header;
    for (int i = sl->level - 1; i >= 0; i--) {
        while (x->level[i].forward &&
               traversed + x->level[i].span <= rank) {
            traversed += x->level[i].span;
            x = x->level[i].forward;
        }
        if (traversed == rank) return x;
    }
    return NULL;
}

/* First node whose score lies in the range: score >= min (or
   > min when min_excl), and score <= max (or < max when max_excl).
   Returns NULL when no node matches. The caller must have checked
   min <= max. */
static zslNode *zsl_first_in_range(zsl *sl, double min, int min_excl,
                                   double max, int max_excl) {
    zslNode *x = sl->header;
    for (int i = sl->level - 1; i >= 0; i--) {
        while (x->level[i].forward &&
               (min_excl ? x->level[i].forward->score <= min
                         : x->level[i].forward->score < min))
            x = x->level[i].forward;
    }
    x = x->level[0].forward;
    if (!x) return NULL;
    if (max_excl ? x->score >= max : x->score > max) return NULL;
    return x;
}

#define ZDICT_INIT_CAP 16

static zdict *zdict_new(void) {
    zdict *d = calloc(1, sizeof(zdict));
    if (!d) return NULL;
    d->cap = ZDICT_INIT_CAP;
    d->buckets = calloc(d->cap, sizeof(zdictEntry *));
    if (!d->buckets) {
        free(d);
        return NULL;
    }
    return d;
}

static void zdict_free(zdict *d) {
    if (!d) return;
    for (size_t i = 0; i < d->cap; i++) {
        zdictEntry *en = d->buckets[i];
        while (en) {
            zdictEntry *next = en->next;
            free(en);
            en = next;
        }
    }
    free(d->buckets);
    free(d);
}

static zslNode *zdict_find(zdict *d, const char *member) {
    size_t idx = hash_key(member) % d->cap;
    for (zdictEntry *en = d->buckets[idx]; en; en = en->next)
        if (strcmp(en->node->member, member) == 0) return en->node;
    return NULL;
}

static int zdict_grow(zdict *d) {
    size_t ncap = d->cap * 2;
    zdictEntry **nb = calloc(ncap, sizeof(zdictEntry *));
    if (!nb) return 0;
    for (size_t i = 0; i < d->cap; i++) {
        zdictEntry *en = d->buckets[i];
        while (en) {
            zdictEntry *next = en->next;
            size_t idx = hash_key(en->node->member) % ncap;
            en->next = nb[idx];
            nb[idx] = en;
            en = next;
        }
    }
    free(d->buckets);
    d->buckets = nb;
    d->cap = ncap;
    return 1;
}

/* Point the member's dict entry at node, adding the entry when the
   member is new. Returns 0 on OOM; replacing an existing entry
   cannot fail. */
static int zdict_set(zdict *d, zslNode *node) {
    size_t idx = hash_key(node->member) % d->cap;
    for (zdictEntry *en = d->buckets[idx]; en; en = en->next)
        if (strcmp(en->node->member, node->member) == 0) {
            en->node = node;
            return 1;
        }
    if (d->count + 1 > d->cap * 3 / 4 && !zdict_grow(d)) return 0;
    idx = hash_key(node->member) % d->cap;
    zdictEntry *en = malloc(sizeof(zdictEntry));
    if (!en) return 0;
    en->node = node;
    en->next = d->buckets[idx];
    d->buckets[idx] = en;
    d->count++;
    return 1;
}

static void zdict_remove(zdict *d, const char *member) {
    size_t idx = hash_key(member) % d->cap;
    zdictEntry **pp = &d->buckets[idx];
    while (*pp) {
        if (strcmp((*pp)->node->member, member) == 0) {
            zdictEntry *dead = *pp;
            *pp = dead->next;
            free(dead);
            d->count--;
            return;
        }
        pp = &(*pp)->next;
    }
}

static void zset_free(ZSet *z) {
    if (!z) return;
    zdict_free(z->dict);
    zsl_free(z->sl);
    free(z);
}

static void entry_free(Entry *e) {
    free(e->key);
    if (e->type == ENTRY_LIST) list_free(e->list);
    else if (e->type == ENTRY_SET) set_free(e->set);
    else if (e->type == ENTRY_HASH) hash_free(e->hash);
    else if (e->type == ENTRY_ZSET) zset_free(e->zset);
    else if (e->type == ENTRY_STREAM) stream_free(e->stream);
    else free(e->value);
    free(e);
}

/* Tombstones: the last 1024 deleted keys keep the version their
   deletion stamped, so WATCH can tell a key was created and deleted
   again — without one, a missing key reads version 0 before and
   after the round trip, and the abort is not detected. The table is
   bounded: when it is full the oldest tombstone goes, so under very
   heavy delete churn a round trip older than the table can still
   slip past a watch. */
#define TOMBSTONE_CAP 1024

/* Record that key was deleted: stamp it with the next modification
   sequence number, so any WATCH recorded before the deletion reads
   a different version afterwards. */
static void store_tombstone_note(Store *s, const char *key) {
    unsigned long long ver = ++s->mod_seq;
    if (s->on_change) s->on_change(s->hook_arg, key);
    for (size_t i = 0; i < s->tombs_len; i++) {
        if (s->tombs[i].key && strcmp(s->tombs[i].key, key) == 0) {
            s->tombs[i].version = ver;
            s->tombs[i].seq = ++s->tombs_seq;
            return;
        }
    }
    if (!s->tombs) {
        s->tombs = calloc(TOMBSTONE_CAP, sizeof(Tombstone));
        if (!s->tombs) return;
        s->tombs_cap = TOMBSTONE_CAP;
    }
    size_t slot;
    if (s->tombs_len < s->tombs_cap) {
        slot = s->tombs_len++;
    } else {
        /* Full: evict the oldest tombstone. */
        slot = 0;
        for (size_t i = 1; i < s->tombs_len; i++)
            if (s->tombs[i].seq < s->tombs[slot].seq) slot = i;
        free(s->tombs[slot].key);
        s->tombs[slot].key = NULL;
    }
    s->tombs[slot].key = strdup(key);
    if (!s->tombs[slot].key) return;
    s->tombs[slot].version = ver;
    s->tombs[slot].seq = ++s->tombs_seq;
}

/* The version a deleted key's tombstone carries, or 0 when the key
   was never deleted recently. */
static unsigned long long store_tombstone_version(Store *s,
                                                  const char *key) {
    for (size_t i = 0; i < s->tombs_len; i++)
        if (s->tombs[i].key && strcmp(s->tombs[i].key, key) == 0)
            return s->tombs[i].version;
    return 0;
}

/* Drop every tombstone: a flush wipes the slate, and the flush
   sequence already invalidates every watch. */
static void store_tombstones_clear(Store *s) {
    for (size_t i = 0; i < s->tombs_len; i++) {
        free(s->tombs[i].key);
        s->tombs[i].key = NULL;
        s->tombs[i].version = 0;
        s->tombs[i].seq = 0;
    }
    s->tombs_len = 0;
}

/* Drop a key from the store: note the deletion for WATCH, then free
   the entry. The caller has already unlinked it from its bucket. */
static void store_drop_entry(Store *s, Entry *e) {
    store_tombstone_note(s, e->key);
    entry_free(e);
}

static ZSet *zset_new(void) {
    ZSet *z = calloc(1, sizeof(ZSet));
    if (!z) return NULL;
    z->sl = zsl_create();
    z->dict = zdict_new();
    if (!z->sl || !z->dict) {
        zset_free(z);
        return NULL;
    }
    return z;
}

/* The node for member, or NULL when absent. O(1) via the dict. */
static zslNode *zset_find(ZSet *z, const char *member) {
    return zdict_find(z->dict, member);
}

/* Set member to score. Returns 1 new, 0 updated (score changed),
   2 no-op (member already had exactly that score), -1 = OOM. */
static int zset_put(ZSet *z, const char *member, double score) {
    zslNode *node = zset_find(z, member);
    if (!node) {
        zslNode *n = zsl_insert(z->sl, score, member);
        if (!n) return -1;
        if (!zdict_set(z->dict, n)) {
            zslNode *gone = zsl_delete(z->sl, score, member);
            if (gone) {
                free(gone->member);
                free(gone);
            }
            return -1;
        }
        z->len++;
        return 1;
    }
    if (node->score == score) return 2;
    /* A changed score can move the member: insert at the new
       position first, then drop the old node, so an OOM on the
       insert leaves the set untouched. */
    zslNode *n = zsl_insert(z->sl, score, member);
    if (!n) return -1;
    zslNode *old = zsl_delete(z->sl, node->score, member);
    zdict_set(z->dict, n);
    if (old) {
        free(old->member);
        free(old);
    }
    return 0;
}

/* Remove a member. Returns 1 removed, 0 when the member was absent. */
static int zset_remove(ZSet *z, const char *member) {
    zslNode *node = zset_find(z, member);
    if (!node) return 0;
    zdict_remove(z->dict, member);
    zslNode *gone = zsl_delete(z->sl, node->score, member);
    if (gone) {
        free(gone->member);
        free(gone);
    }
    z->len--;
    return 1;
}

/* Visit every member in (score, member) order: level 0 of the skip
   list is the set in order. */
int zset_foreach(const ZSet *z, zset_foreach_fn fn, void *arg) {
    if (!z || !z->sl) return -1;
    for (zslNode *n = z->sl->header->level[0].forward; n;
         n = n->level[0].forward) {
        int rc = fn(n->member, n->score, arg);
        if (rc) return rc;
    }
    return 0;
}

static Hash *hash_new(void) {
    Hash *h = calloc(1, sizeof(Hash));
    if (!h) return NULL;
    h->cap = 8;
    h->fields = calloc(h->cap, sizeof(char *));
    h->values = calloc(h->cap, sizeof(char *));
    h->field_expire = malloc(h->cap * sizeof(long long));
    h->dict = hdict_new();
    if (!h->fields || !h->values || !h->field_expire || !h->dict) {
        hash_free(h);
        return NULL;
    }
    for (size_t i = 0; i < h->cap; i++) h->field_expire[i] = -1;
    return h;
}

/* Index of field, or -1 when absent. */
static long long hash_find(Hash *h, const char *field) {
    return hdict_find(h->dict, field);
}

/* Set field to value, adding it if absent. Returns 1 new, 0 updated,
   -1 = OOM. clear_ttl mirrors Redis: an HSET that overwrites a field
   clears that field's expiry, while an increment (HINCRBY and
   friends) leaves it alone. A new field never has an expiry.
   changed_out, when given, reports whether the stored state moved:
   1 for a new field, or for an existing field whose value differs or
   whose expiry this write clears; 0 when an existing field is
   overwritten with the identical value and keeps no expiry — so the
   caller can tell a no-op write from a real change without a second
   lookup of its own. */
static int hash_put(Hash *h, const char *field, const char *value,
                    int clear_ttl, int *changed_out) {
    long long idx = hash_find(h, field);
    if (idx >= 0) {
        char *v = strdup(value);
        if (!v) return -1;
        if (changed_out)
            *changed_out = strcmp(h->values[idx], value) != 0 ||
                           (clear_ttl && h->field_expire[idx] != -1);
        free(h->values[idx]);
        h->values[idx] = v;
        if (clear_ttl) h->field_expire[idx] = -1;
        return 0;
    }
    char *f = strdup(field);
    char *v = strdup(value);
    if (!f || !v) {
        free(f);
        free(v);
        return -1;
    }
    if (h->len == h->cap) {
        size_t ncap = h->cap * 2;
        char **nf = realloc(h->fields, ncap * sizeof(char *));
        char **nv = realloc(h->values, ncap * sizeof(char *));
        long long *ne = realloc(h->field_expire, ncap * sizeof(long long));
        if (!nf || !nv || !ne) {
            free(f);
            free(v);
            return -1;
        }
        h->fields = nf;
        h->values = nv;
        h->field_expire = ne;
        h->cap = ncap;
    }
    h->fields[h->len] = f;
    h->values[h->len] = v;
    h->field_expire[h->len] = -1;
    h->len++;
    if (!hdict_set(h->dict, f, h->len - 1)) {
        /* The field is appended but unindexed; roll the append back
           rather than leave a field no lookup can find. */
        h->len--;
        free(h->fields[h->len]);
        free(h->values[h->len]);
        h->fields[h->len] = NULL;
        h->values[h->len] = NULL;
        h->field_expire[h->len] = -1;
        return -1;
    }
    if (changed_out) *changed_out = 1;
    return 1;
}

/* Remove field if present, preserving insertion order of the rest.
   Returns 1 removed, 0 absent. */
static int hash_remove(Hash *h, const char *field) {
    long long idx = hash_find(h, field);
    if (idx < 0) return 0;
    hdict_remove(h->dict, field);
    free(h->fields[idx]);
    free(h->values[idx]);
    for (size_t i = (size_t)idx + 1; i < h->len; i++) {
        h->fields[i - 1] = h->fields[i];
        h->values[i - 1] = h->values[i];
        h->field_expire[i - 1] = h->field_expire[i];
    }
    h->len--;
    h->fields[h->len] = NULL;
    h->values[h->len] = NULL;
    h->field_expire[h->len] = -1;
    /* The fields that moved down one slot need their dict indexes
       moved with them; re-indexing an existing field cannot fail. */
    for (size_t i = (size_t)idx; i < h->len; i++)
        hdict_set(h->dict, h->fields[i], i);
    return 1;
}

/* Remove every field whose expiry has passed. Returns the number
   removed. Walked from the end so a removal never shifts the
   indexes of the fields still to visit. */
static int hash_purge_expired(Hash *h, long long now) {
    int removed = 0;
    for (long long i = (long long)h->len - 1; i >= 0; i--) {
        if (h->field_expire[i] != -1 && now >= h->field_expire[i]) {
            hash_remove(h, h->fields[i]);
            removed++;
        }
    }
    return removed;
}

/* Lazy field expiry for one hash entry: drop the fields whose time
   is up, and delete the entry itself when its last field goes, as
   in Redis. pp is the bucket link pointing at e. Returns 1 when
   the entry was deleted, 0 otherwise. A purge that removes fields
   is a real change, so it bumps the version and invalidates a
   WATCH, exactly as a key expiring does. */
static int entry_purge_expired_fields(Store *s, Entry *e, Entry **pp) {
    if (e->type != ENTRY_HASH) return 0;
    if (hash_purge_expired(e->hash, now_ms()) == 0) return 0;
    if (e->hash->len == 0) {
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
        /* The key died of expiry, so it is an expired key for
           INFO, exactly as a whole-key TTL running out is. */
        s->stat_expired_keys++;
        return 1;
    }
    entry_touch(s, e);
    return 0;
}

static Set *set_new(void) {
    Set *st = calloc(1, sizeof(Set));
    if (!st) return NULL;
    st->cap = 8;
    st->members = calloc(st->cap, sizeof(char *));
    if (!st->members) {
        free(st);
        return NULL;
    }
    st->dict = sdict_new();
    if (!st->dict) {
        free(st->members);
        free(st);
        return NULL;
    }
    return st;
}

/* Index of member, or -1 when absent. O(1) via the member dict. */
static long long set_find(Set *st, const char *member) {
    return sdict_find(st->dict, member);
}

/* Add member if absent. Returns 1 added, 0 already present, -1 = OOM. */
static int set_add(Set *st, const char *member) {
    if (set_find(st, member) >= 0) return 0;
    char *m = strdup(member);
    if (!m) return -1;
    if (st->len == st->cap) {
        size_t ncap = st->cap * 2;
        char **nm = realloc(st->members, ncap * sizeof(char *));
        if (!nm) {
            free(m);
            return -1;
        }
        st->members = nm;
        st->cap = ncap;
    }
    st->members[st->len] = m;
    if (!sdict_set(st->dict, m, st->len)) {
        /* The dict insert failed (OOM): roll the array append back
           so the set and its dict stay in agreement. */
        free(m);
        return -1;
    }
    st->len++;
    return 1;
}

/* Remove member if present. Returns 1 removed, 0 absent. The last
   member swaps into the hole, as before, and is re-indexed in the
   dict so a later lookup finds it at its new slot. */
static int set_remove(Set *st, const char *member) {
    long long idx = set_find(st, member);
    if (idx < 0) return 0;
    sdict_remove(st->dict, member);
    free(st->members[idx]);
    st->len--;
    if ((size_t)idx != st->len) {
        st->members[idx] = st->members[st->len];
        sdict_set(st->dict, st->members[idx], (size_t)idx);
    }
    st->members[st->len] = NULL;
    return 1;
}

static List *list_new(void) {
    List *l = calloc(1, sizeof(List));
    if (!l) return NULL;
    l->cap = 8;
    l->items = calloc(l->cap, sizeof(char *));
    if (!l->items) {
        free(l);
        return NULL;
    }
    return l;
}

/* Double capacity, re-laying elements out from index 0. */
static int list_grow(List *l) {
    size_t ncap = l->cap * 2;
    char **ni = calloc(ncap, sizeof(char *));
    if (!ni) return 0;
    for (size_t i = 0; i < l->len; i++)
        ni[i] = l->items[(l->head + i) % l->cap];
    free(l->items);
    l->items = ni;
    l->cap = ncap;
    l->head = 0;
    return 1;
}

static int list_push_head(List *l, const char *elem) {
    char *e = strdup(elem);
    if (!e) return 0;
    if (l->len == l->cap && !list_grow(l)) {
        free(e);
        return 0;
    }
    l->head = (l->head + l->cap - 1) % l->cap;
    l->items[l->head] = e;
    l->len++;
    return 1;
}

static int list_push_tail(List *l, const char *elem) {
    char *e = strdup(elem);
    if (!e) return 0;
    if (l->len == l->cap && !list_grow(l)) {
        free(e);
        return 0;
    }
    l->items[(l->head + l->len) % l->cap] = e;
    l->len++;
    return 1;
}

static char *list_pop_head(List *l) {
    if (l->len == 0) return NULL;
    char *e = l->items[l->head];
    l->items[l->head] = NULL;
    l->head = (l->head + 1) % l->cap;
    l->len--;
    return e;
}

static char *list_pop_tail(List *l) {
    if (l->len == 0) return NULL;
    size_t idx = (l->head + l->len - 1) % l->cap;
    char *e = l->items[idx];
    l->items[idx] = NULL;
    l->len--;
    return e;
}

void store_free(Store *s) {
    if (!s) return;
    store_flush(s);
    free(s->buckets);
    free(s->tombs);
    free(s->stats_last_key);
    free(s);
}

static void store_resize(Store *s) {
    size_t ncap = s->cap * 2;
    Entry **nb = calloc(ncap, sizeof(Entry *));
    if (!nb) return;
    for (size_t i = 0; i < s->cap; i++) {
        Entry *e = s->buckets[i];
        while (e) {
            Entry *next = e->next;
            size_t idx = hash_key(e->key) % ncap;
            e->next = nb[idx];
            nb[idx] = e;
            e = next;
        }
    }
    free(s->buckets);
    s->buckets = nb;
    s->cap = ncap;
}

void store_stats_begin_command(Store *s, int count_lookups) {
    s->stats_epoch++;
    s->stats_counting = count_lookups;
}

void store_stats_reset(Store *s) {
    s->stat_keyspace_hits = 0;
    s->stat_keyspace_misses = 0;
    s->stat_expired_keys = 0;
    s->stat_evicted_keys = 0;
    s->stats_last_epoch = 0; /* no lookup is mid-dedupe across a reset */
}

/* Count one key lookup toward INFO's keyspace_hits/misses, when a
   command is running. Back-to-back repeats of the same key with
   the same outcome count once (see store.h): the type check plus
   the operation is one logical lookup, as in Redis. */
static void store_count_lookup(Store *s, const char *key, int hit) {
    if (!s->stats_counting) return;
    if (s->stats_last_epoch == s->stats_epoch &&
        s->stats_last_hit == hit && s->stats_last_key &&
        strcmp(s->stats_last_key, key) == 0)
        return;
    size_t n = strlen(key) + 1;
    if (n > s->stats_last_cap) {
        char *nb = realloc(s->stats_last_key, n);
        if (nb) {
            s->stats_last_key = nb;
            s->stats_last_cap = n;
        }
    }
    if (s->stats_last_key && n <= s->stats_last_cap) {
        memcpy(s->stats_last_key, key, n);
        s->stats_last_epoch = s->stats_epoch;
        s->stats_last_hit = hit;
    } else {
        s->stats_last_epoch = 0; /* OOM: count, but dedupe nothing */
    }
    if (hit) s->stat_keyspace_hits++;
    else s->stat_keyspace_misses++;
}

/* Find entry; if found but expired, delete it and return NULL.
   A hash found here also has its expired fields purged first, so
   every access — read, write, EXISTS, TYPE, TTL, WATCH — sees
   only live fields, and a hash emptied by field expiry reads as
   a missing key. */
static Entry *store_find_hashed(Store *s, const char *key, unsigned long h,
                                Entry ***prev_out) {
    /* CLIENT TRACKING records the keys a read command looks up,
       misses included: a cached nil is stale the moment the key
       is created. The server's hook decides whether this lookup
       counts (only read commands from a tracking client do). */
    if (s->on_access) s->on_access(s->hook_arg, key);
    size_t idx = h % s->cap;
    Entry **prev = &s->buckets[idx];
    Entry *e = *prev;
    while (e) {
        if (strcmp(e->key, key) == 0) {
            if (entry_expired(e)) {
                *prev = e->next;
                store_drop_entry(s, e);
                s->count--;
                s->stat_expired_keys++;
                store_count_lookup(s, key, 0);
                return NULL;
            }
            if (e->type == ENTRY_HASH &&
                entry_purge_expired_fields(s, e, prev)) {
                /* Emptied by field expiry: the purge counted the
                   expired key; the lookup itself is a miss. */
                store_count_lookup(s, key, 0);
                return NULL;
            }
            if (prev_out) *prev_out = prev;
            store_count_lookup(s, key, 1);
            return e;
        }
        prev = &e->next;
        e = e->next;
    }
    store_count_lookup(s, key, 0);
    return NULL;
}

static Entry *store_find(Store *s, const char *key, Entry ***prev_out) {
    return store_find_hashed(s, key, hash_key(key), prev_out);
}

/* Stamp an entry with the next modification sequence number: every
   real change to a key calls this, so WATCH can tell the key moved.
   A write that changes nothing (SADD of a member already present,
   HSET of an identical value) does not touch the version. */
static void entry_touch(Store *s, Entry *e) {
    e->version = ++s->mod_seq;
    if (s->on_change) s->on_change(s->hook_arg, e->key);
}

/* Stamp an entry as accessed: the logical clock moves (approximate
   LRU eviction orders on it) and the wall-clock time is recorded
   alongside it, so OBJECT IDLETIME can answer in real seconds. The
   two stamps always move together; every site that used to write
   last_access directly calls this instead. */
static void entry_access(Store *s, Entry *e) {
    /* CLIENT NO-TOUCH: this command's accesses do not move the
       stamps, so a monitoring scan cannot make cold keys look
       hot. A brand-new entry (never stamped) still gets its
       creation stamp, or it would be born idle and evict first. */
    if (s->no_touch && e->last_access_ms != 0) return;
    e->last_access = ++s->clock;
    e->last_access_ms = now_ms();
}

int store_set(Store *s, const char *key, const char *value, long long expire_at) {
    return store_set_len(s, key, value, strlen(value), expire_at);
}

int store_set_len(Store *s, const char *key, const char *value, size_t vlen,
                  long long expire_at) {
    /* Hash the key once: the lookup and the insert below share it,
       instead of hashing twice (once to find, once to place). */
    unsigned long h = hash_key(key);
    Entry *e = store_find_hashed(s, key, h, NULL);
    if (e) {
        char *nv = malloc(vlen + 1);
        if (!nv) return 0;
        memcpy(nv, value, vlen);
        nv[vlen] = '\0';
        if (e->type == ENTRY_LIST) {
            /* SET replaces the key wholesale, whatever it held. */
            list_free(e->list);
            e->list = NULL;
            e->type = ENTRY_STRING;
        } else if (e->type == ENTRY_SET) {
            set_free(e->set);
            e->set = NULL;
            e->type = ENTRY_STRING;
        } else if (e->type == ENTRY_HASH) {
            hash_free(e->hash);
            e->hash = NULL;
            e->type = ENTRY_STRING;
        } else if (e->type == ENTRY_ZSET) {
            zset_free(e->zset);
            e->zset = NULL;
            e->type = ENTRY_STRING;
        } else if (e->type == ENTRY_STREAM) {
            stream_free(e->stream);
            e->stream = NULL;
            e->type = ENTRY_STRING;
        }
        free(e->value);
        e->value = nv;
        e->value_len = vlen;
        e->expire_at = expire_at;
        entry_access(s, e);
        entry_touch(s, e);
        return 1;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return 0;
    e->key = strdup(key);
    e->value = malloc(vlen + 1);
    if (!e->key || !e->value) {
        entry_free(e);
        return 0;
    }
    memcpy(e->value, value, vlen);
    e->value[vlen] = '\0';
    e->value_len = vlen;
    e->type = ENTRY_STRING;
    e->expire_at = expire_at;
    entry_access(s, e);
    entry_touch(s, e);
    size_t idx = h % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return 1;
}

char *store_get(Store *s, const char *key) {
    size_t len;
    return store_get_len(s, key, &len);
}

char *store_get_len(Store *s, const char *key, size_t *len_out) {
    Entry *e = store_find(s, key, NULL);
    if (!e || e->type != ENTRY_STRING) return NULL;
    entry_access(s, e);
    char *copy = malloc(e->value_len + 1);
    if (!copy) return NULL;
    memcpy(copy, e->value, e->value_len);
    copy[e->value_len] = '\0';
    if (len_out) *len_out = e->value_len;
    return copy;
}

/* Strict integer parse: the whole string must be one integer. */
static int parse_ll(const char *s, long long *out) {
    if (!s || !*s) return 0;
    char *end = NULL;
    errno = 0;
    long long v = strtoll(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0') return 0;
    *out = v;
    return 1;
}

/* Strict double parse: the whole string must be one number, and NaN
   is rejected (Redis refuses NaN field values too). Infinities are
   accepted here; the caller decides whether an infinite result is
   an overflow. */
static int parse_double(const char *s, double *out) {
    if (!s || !*s) return 0;
    char *end = NULL;
    errno = 0;
    double v = strtod(s, &end);
    if (errno != 0 || end == s || *end != '\0' || isnan(v)) return 0;
    *out = v;
    return 1;
}

int store_incr(Store *s, const char *key, long long delta, long long *out) {
    Entry *e = store_find(s, key, NULL);
    long long v = 0;
    if (e) {
        if (e->type != ENTRY_STRING) return -1;
        /* A value holding a NUL byte is not an integer, even when it
           starts with digits: parse_ll would stop at the NUL. */
        if (e->value_len != strlen(e->value) || !parse_ll(e->value, &v)) return -2;
    }
    v += delta;
    char vbuf[32];
    snprintf(vbuf, sizeof(vbuf), "%lld", v);
    if (e) {
        /* Update the stored string in place when it fits; grow the
           allocation only when the new decimal form is longer than
           the old one. The expiry is untouched, so the TTL survives. */
        size_t nlen = strlen(vbuf);
        if (nlen > e->value_len) {
            char *nv = realloc(e->value, nlen + 1);
            if (!nv) return -3;
            e->value = nv;
        }
        memcpy(e->value, vbuf, nlen + 1);
        e->value_len = nlen;
        entry_access(s, e);
        entry_touch(s, e);
    } else {
        if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
            store_resize(s);
        e = calloc(1, sizeof(Entry));
        if (!e) return -3;
        e->key = strdup(key);
        e->value = strdup(vbuf);
        if (!e->key || !e->value) {
            entry_free(e);
            return -3;
        }
        e->value_len = strlen(vbuf);
        e->type = ENTRY_STRING;
        e->expire_at = -1;
        entry_access(s, e);
        entry_touch(s, e);
        size_t idx = hash_key(key) % s->cap;
        e->next = s->buckets[idx];
        s->buckets[idx] = e;
        s->count++;
    }
    *out = v;
    return 0;
}

long long store_append(Store *s, const char *key, const char *value) {
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_STRING) return -1;
        /* Grow the stored string in place; the expiry is untouched,
           so APPEND preserves the TTL, as in Redis. The old length
           is value_len, not strlen: a value SETRANGE padded with
           zero bytes appends after the padding, not inside it. */
        size_t old = e->value_len;
        size_t add = strlen(value);
        char *nv = realloc(e->value, old + add + 1);
        if (!nv) return -2;
        e->value = nv;
        memcpy(e->value + old, value, add + 1);
        e->value_len = old + add;
        entry_access(s, e);
        entry_touch(s, e);
        return (long long)(old + add);
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    e->value = strdup(value);
    if (!e->key || !e->value) {
        entry_free(e);
        return -2;
    }
    e->value_len = strlen(value);
    e->type = ENTRY_STRING;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return (long long)strlen(value);
}

int store_getrange(Store *s, const char *key, long long start, long long stop,
                   char **out, size_t *n_out) {
    Entry *e = store_find(s, key, NULL);
    *out = NULL;
    *n_out = 0;
    if (!e) return 0; /* missing key: empty string, as in Redis */
    if (e->type != ENTRY_STRING) return -1;
    entry_access(s, e);
    long long len = (long long)e->value_len;
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop || start >= len) {
        /* Empty range: still a valid (empty) reply. */
        char *empty = malloc(1);
        if (!empty) return -2;
        empty[0] = '\0';
        *out = empty;
        *n_out = 0;
        return 0;
    }
    size_t n = (size_t)(stop - start + 1);
    char *buf = malloc(n + 1);
    if (!buf) return -2;
    memcpy(buf, e->value + start, n);
    buf[n] = '\0';
    *out = buf;
    *n_out = n;
    return 0;
}

long long store_setrange(Store *s, const char *key, long long offset,
                         const char *value, size_t vlen) {
    if (offset < 0) return -3;
    if (vlen == 0) {
        /* An empty write changes nothing and creates nothing, as in
           Redis: just report the current length. */
        Entry *e = store_find(s, key, NULL);
        if (!e) return 0;
        if (e->type != ENTRY_STRING) return -1;
        return (long long)e->value_len;
    }
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_STRING) return -1;
        /* Grow to cover the write, zero-filling the gap; the expiry
           is untouched, so SETRANGE preserves the TTL, as in Redis. */
        size_t off = (size_t)offset;
        size_t newlen = off + vlen > e->value_len ? off + vlen : e->value_len;
        char *nv = realloc(e->value, newlen + 1);
        if (!nv) return -2;
        e->value = nv;
        if (off > e->value_len)
            memset(e->value + e->value_len, 0, off - e->value_len);
        memcpy(e->value + off, value, vlen);
        e->value[newlen] = '\0';
        e->value_len = newlen;
        entry_access(s, e);
        entry_touch(s, e);
        return (long long)newlen;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    size_t off = (size_t)offset;
    size_t newlen = off + vlen;
    e->value = malloc(newlen + 1);
    if (!e->key || !e->value) {
        entry_free(e);
        return -2;
    }
    /* A missing key is created zero-padded up to the offset. */
    if (off > 0) memset(e->value, 0, off);
    memcpy(e->value + off, value, vlen);
    e->value[newlen] = '\0';
    e->value_len = newlen;
    e->type = ENTRY_STRING;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return (long long)newlen;
}

/* Bit offsets are byte-major: bit 0 is the high bit of byte 0, as in
   Redis. The largest legal offset is 2^32-1 bits, the last bit of a
   512 MB string, which is Redis's maximum string size. */
#define BIT_MAX_OFFSET 4294967295LL

int store_setbit(Store *s, const char *key, long long offset, int value,
                 int *old_out, int *changed_out) {
    if (offset < 0 || offset > BIT_MAX_OFFSET) return -3;
    size_t byte = (size_t)(offset / 8);
    unsigned char mask = (unsigned char)(0x80 >> (offset % 8));
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_STRING) return -1;
        if (byte >= e->value_len) {
            /* The bit is past the end, so it reads 0, and setting it
               grows the value with zero bytes; the expiry is
               untouched, so SETBIT preserves the TTL, as in Redis. */
            size_t newlen = byte + 1;
            char *nv = realloc(e->value, newlen + 1);
            if (!nv) return -2;
            e->value = nv;
            memset(e->value + e->value_len, 0, newlen - e->value_len);
            e->value[newlen] = '\0';
            e->value_len = newlen;
            if (value) e->value[byte] |= (char)mask;
            entry_access(s, e);
            entry_touch(s, e);
            *old_out = 0;
            *changed_out = 1;
            return 0;
        }
        int old = (((unsigned char)e->value[byte] & mask) != 0);
        *old_out = old;
        if (old == value) {
            /* The bit already holds the requested value: nothing
               changes, so no version bump and no log — a no-op write
               does not invalidate a WATCH, as with SADD of a member
               already present. */
            *changed_out = 0;
            entry_access(s, e);
            return 0;
        }
        if (value) e->value[byte] |= (char)mask;
        else e->value[byte] &= (char)~mask;
        entry_access(s, e);
        entry_touch(s, e);
        *changed_out = 1;
        return 0;
    }
    /* A missing key is created zero-padded up to the byte, as in
       Redis — even when the bit being set is 0, the key comes into
       being, holding a string of zero bytes. */
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    size_t newlen = byte + 1;
    e->value = calloc(newlen + 1, 1);
    if (!e->key || !e->value) {
        entry_free(e);
        return -2;
    }
    if (value) e->value[byte] |= (char)mask;
    e->value_len = newlen;
    e->type = ENTRY_STRING;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    *old_out = 0;
    *changed_out = 1;
    return 0;
}

int store_getbit(Store *s, const char *key, long long offset, int *out) {
    if (offset < 0 || offset > BIT_MAX_OFFSET) return -3;
    Entry *e = store_find(s, key, NULL);
    if (!e) {
        *out = 0;
        return 0;
    }
    if (e->type != ENTRY_STRING) return -1;
    entry_access(s, e);
    size_t byte = (size_t)(offset / 8);
    if (byte >= e->value_len) {
        *out = 0;
        return 0;
    }
    *out = (((unsigned char)e->value[byte] >> (7 - (offset % 8))) & 1);
    return 0;
}

int store_bitcount(Store *s, const char *key, long long start, long long end,
                   int has_range, long long *out) {
    Entry *e = store_find(s, key, NULL);
    *out = 0;
    if (!e) return 0; /* missing key: 0, as in Redis */
    if (e->type != ENTRY_STRING) return -1;
    entry_access(s, e);
    long long len = (long long)e->value_len;
    long long lo = 0, hi = len - 1;
    if (has_range) {
        /* Byte indexes, Redis GETRANGE-style: negative counts from
           the end, out-of-range ends are clamped. */
        lo = start < 0 ? start + len : start;
        hi = end < 0 ? end + len : end;
        if (lo < 0) lo = 0;
        if (hi >= len) hi = len - 1;
        if (lo > hi || lo >= len) return 0;
    }
    long long n = 0;
    for (long long i = lo; i <= hi; i++)
        n += __builtin_popcount((unsigned char)e->value[i]);
    *out = n;
    return 0;
}

int store_bitop(Store *s, int op, const char *dest, const char **keys, int nkeys,
                long long *len_out, int *changed_out) {
    *len_out = 0;
    *changed_out = 0;
    /* A non-string destination is an error even when the result
       would be empty, as in Redis. */
    Entry *de = store_find(s, dest, NULL);
    if (de && de->type != ENTRY_STRING) return -1;
    char **vals = calloc((size_t)nkeys, sizeof(char *));
    size_t *lens = calloc((size_t)nkeys, sizeof(size_t));
    if (!vals || !lens) {
        free(vals);
        free(lens);
        return -2;
    }
    size_t maxlen = 0;
    for (int i = 0; i < nkeys; i++) {
        Entry *e = store_find(s, keys[i], NULL);
        if (e && e->type != ENTRY_STRING) {
            for (int j = 0; j < i; j++) free(vals[j]);
            free(vals);
            free(lens);
            return -1;
        }
        if (!e) continue; /* a missing source counts as empty */
        vals[i] = store_get_len(s, keys[i], &lens[i]);
        if (!vals[i]) {
            for (int j = 0; j < i; j++) free(vals[j]);
            free(vals);
            free(lens);
            return -2;
        }
        if (lens[i] > maxlen) maxlen = lens[i];
    }
    *len_out = (long long)maxlen;
    if (maxlen == 0) {
        /* Every source is missing: the result is empty and the
           destination key is deleted, as in Redis. */
        free(vals);
        free(lens);
        if (de) {
            store_del(s, dest);
            *changed_out = 1;
        }
        return 0;
    }
    char *res = calloc(maxlen, 1);
    if (!res) {
        for (int i = 0; i < nkeys; i++) free(vals[i]);
        free(vals);
        free(lens);
        return -2;
    }
    switch (op) {
    case BITOP_AND:
        if (vals[0]) memcpy(res, vals[0], lens[0]);
        for (int i = 1; i < nkeys; i++) {
            for (size_t b = 0; b < lens[i]; b++) res[b] &= vals[i][b];
            /* Bytes past the end of this source count as zero, so
               AND zeroes them in the result — a missing source
               zeroes the whole result, as in Redis. */
            for (size_t b = lens[i]; b < maxlen; b++) res[b] = 0;
        }
        break;
    case BITOP_OR:
        for (int i = 0; i < nkeys; i++)
            for (size_t b = 0; b < lens[i]; b++) res[b] |= vals[i][b];
        break;
    case BITOP_XOR:
        for (int i = 0; i < nkeys; i++)
            for (size_t b = 0; b < lens[i]; b++) res[b] ^= vals[i][b];
        break;
    case BITOP_NOT: /* exactly one source, enforced by the caller */
        for (size_t b = 0; b < lens[0]; b++) res[b] = (char)~vals[0][b];
        break;
    }
    for (int i = 0; i < nkeys; i++) free(vals[i]);
    free(vals);
    free(lens);
    /* A result identical to what the destination already holds
       changes nothing: no version bump, no log, as with SETBIT. */
    if (de && de->value_len == maxlen && memcmp(de->value, res, maxlen) == 0) {
        free(res);
        return 0;
    }
    /* Overwrites the destination wholesale and clears its TTL, like
       a SET; the sources were all copied first, so the destination
       may also be one of them. */
    if (!store_set_len(s, dest, res, maxlen, -1)) {
        free(res);
        return -2;
    }
    free(res);
    *changed_out = 1;
    return 0;
}

/* BITFIELD helpers. Bit 0 is the high bit of byte 0, as in SETBIT,
   and the first bit of a field is its most significant bit, as in
   Redis: a field's bits run from the highest to the lowest, so the
   raw value is assembled by shifting each bit in from the right. */
static unsigned long long bitfield_get_bits(const char *buf, size_t len,
                                            unsigned long long offset, int bits) {
    unsigned long long raw = 0;
    for (int i = 0; i < bits; i++) {
        unsigned long long pos = offset + (unsigned long long)i;
        size_t byte = (size_t)(pos / 8);
        int bit = 0;
        if (byte < len)
            bit = ((unsigned char)buf[byte] >> (7 - (pos % 8))) & 1;
        raw = (raw << 1) | (unsigned long long)bit;
    }
    return raw;
}

static void bitfield_set_bits(char *buf, unsigned long long offset, int bits,
                              unsigned long long raw) {
    for (int i = 0; i < bits; i++) {
        unsigned long long pos = offset + (unsigned long long)i;
        size_t byte = (size_t)(pos / 8);
        int bit = (int)((raw >> (bits - 1 - i)) & 1ULL);
        if (bit) buf[byte] |= (char)(0x80 >> (pos % 8));
        else buf[byte] &= (char)~(0x80 >> (pos % 8));
    }
}

/* The raw bits of a signed field as a signed value. */
long long store_bitfield_to_signed(unsigned long long raw, int bits) {
    if (bits == 64) return (long long)raw;
    if (raw & (1ULL << (bits - 1)))
        return (long long)(raw - (1ULL << bits));
    return (long long)raw;
}

/* Apply the overflow policy to a SET candidate value `v` for a field
   of this type. Returns 0 and stores the raw bits to write in
   *raw_out, or 1 when the policy is FAIL and v is out of range (the
   caller replies nil and writes nothing). */
static int bitfield_set_value(long long v, int is_signed, int bits,
                              int overflow, unsigned long long *raw_out) {
    unsigned long long mask = bits == 64 ? ~0ULL : ((1ULL << bits) - 1);
    if (is_signed) {
        long long min = bits == 64 ? INT64_MIN : -(1LL << (bits - 1));
        long long max = bits == 64 ? INT64_MAX : (1LL << (bits - 1)) - 1;
        if (overflow == BITFIELD_OVERFLOW_FAIL) {
            if (v < min || v > max) return 1;
        } else if (overflow == BITFIELD_OVERFLOW_SAT) {
            if (v < min) v = min;
            if (v > max) v = max;
        }
    } else {
        unsigned long long max = (1ULL << bits) - 1; /* bits <= 63 */
        if (overflow == BITFIELD_OVERFLOW_FAIL) {
            if (v < 0 || (unsigned long long)v > max) return 1;
        } else if (overflow == BITFIELD_OVERFLOW_SAT) {
            if (v < 0) v = 0;
            if ((unsigned long long)v > max) v = (long long)max;
        }
    }
    *raw_out = (unsigned long long)v & mask;
    return 0;
}

/* Apply the overflow policy to an INCRBY: the field currently holds
   `old_raw`, and `inc` is added to it. Returns 0 and stores the raw
   bits to write in *raw_out, or 1 when the policy is FAIL and the
   sum is out of range (the caller replies nil and writes nothing).
   No wide arithmetic: WRAP adds in the unsigned domain, where the
   addition is defined modulo 2^64 and the mask keeps the low `bits`
   bits of the true sum; SAT and FAIL detect the range crossing
   first, with the int64 overflow checks keeping the signed addition
   exact (a sum past INT64_MAX is past any signed field's max, and a
   sum below INT64_MIN is below any signed field's min). */
static int bitfield_incr_value(unsigned long long old_raw, long long inc,
                               int is_signed, int bits, int overflow,
                               unsigned long long *raw_out) {
    unsigned long long mask = bits == 64 ? ~0ULL : ((1ULL << bits) - 1);
    if (overflow == BITFIELD_OVERFLOW_WRAP) {
        *raw_out = (old_raw + (unsigned long long)inc) & mask;
        return 0;
    }
    if (is_signed) {
        long long old = store_bitfield_to_signed(old_raw, bits);
        long long min = bits == 64 ? INT64_MIN : -(1LL << (bits - 1));
        long long max = bits == 64 ? INT64_MAX : (1LL << (bits - 1)) - 1;
        int over = 0, under = 0;
        long long sum = 0;
        if (inc > 0 && old > INT64_MAX - inc) over = 1;
        else if (inc < 0 && old < INT64_MIN - inc) under = 1;
        else {
            sum = old + inc;
            if (sum > max) over = 1;
            else if (sum < min) under = 1;
        }
        if (over || under) {
            if (overflow == BITFIELD_OVERFLOW_FAIL) return 1;
            sum = over ? max : min;
        }
        *raw_out = (unsigned long long)sum & mask;
        return 0;
    } else {
        unsigned long long max = (1ULL << bits) - 1; /* bits <= 63 */
        int over = 0, under = 0;
        unsigned long long sum = 0;
        if (inc >= 0) {
            sum = old_raw + (unsigned long long)inc; /* at most 2^64-2 */
            if (sum > max) over = 1;
        } else {
            unsigned long long mag = 0 - (unsigned long long)inc;
            if (old_raw < mag) under = 1;
            else sum = old_raw - mag;
        }
        if (over || under) {
            if (overflow == BITFIELD_OVERFLOW_FAIL) return 1;
            sum = over ? max : 0;
        }
        *raw_out = sum & mask;
        return 0;
    }
}

int store_bitfield(Store *s, const char *key, const BitfieldOp *ops, int nops,
                   BitfieldResult *results, int *changed_out) {
    *changed_out = 0;
    for (int i = 0; i < nops; i++) results[i].is_nil = 0, results[i].raw = 0;
    Entry *e = store_find(s, key, NULL);
    if (e && e->type != ENTRY_STRING) return -1;
    int has_write = 0;
    size_t needed = 0;
    for (int i = 0; i < nops; i++) {
        if (ops[i].kind == BITFIELD_GET) continue;
        if (ops[i].offset + (unsigned long long)ops[i].bits > 4294967296ULL)
            return -3;
        has_write = 1;
        size_t end = (size_t)((ops[i].offset + (unsigned long long)ops[i].bits + 7) / 8);
        if (end > needed) needed = end;
    }
    /* A write creates the key zero-padded when missing and grows it
       with zero bytes when a field runs past the end, preserving
       the TTL, as in Redis — even a write that then fails under
       OVERFLOW FAIL leaves the grown string behind, as in Redis. */
    int created = 0;
    if (has_write) {
        if (!e) {
            if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
                store_resize(s);
            e = calloc(1, sizeof(Entry));
            if (!e) return -2;
            e->key = strdup(key);
            e->value = calloc(needed + 1, 1);
            if (!e->key || !e->value) {
                entry_free(e);
                return -2;
            }
            e->value_len = needed;
            e->type = ENTRY_STRING;
            e->expire_at = -1;
            entry_access(s, e);
            entry_touch(s, e);
            size_t idx = hash_key(key) % s->cap;
            e->next = s->buckets[idx];
            s->buckets[idx] = e;
            s->count++;
            created = 1;
        } else if (needed > e->value_len) {
            char *nv = realloc(e->value, needed + 1);
            if (!nv) return -2;
            e->value = nv;
            memset(e->value + e->value_len, 0, needed - e->value_len);
            e->value[needed] = '\0';
            e->value_len = needed;
        }
    }
    /* Remember the bytes before the ops run, so a write that leaves
       every byte identical is a no-op: no version bump, no log, as
       with SETBIT and BITOP. */
    size_t old_len = e ? e->value_len : 0;
    char *old_bytes = NULL;
    if (e && old_len > 0) {
        old_bytes = malloc(old_len);
        if (!old_bytes) return -2;
        memcpy(old_bytes, e->value, old_len);
    }
    if (e) entry_access(s, e);
    for (int i = 0; i < nops; i++) {
        const BitfieldOp *op = &ops[i];
        if (op->kind == BITFIELD_GET) {
            /* A missing key, or bits past the end, read 0. */
            results[i].raw = e ? bitfield_get_bits(e->value, e->value_len,
                                                   op->offset, op->bits) : 0;
            continue;
        }
        unsigned long long old_raw =
            bitfield_get_bits(e->value, e->value_len, op->offset, op->bits);
        unsigned long long new_raw = 0;
        if (op->kind == BITFIELD_SET) {
            if (bitfield_set_value(op->value, op->is_signed, op->bits,
                                   op->overflow, &new_raw)) {
                results[i].is_nil = 1;
                results[i].raw = old_raw;
                continue;
            }
            bitfield_set_bits(e->value, op->offset, op->bits, new_raw);
            results[i].raw = old_raw; /* SET returns the old value */
        } else { /* INCRBY */
            if (bitfield_incr_value(old_raw, op->value, op->is_signed,
                                    op->bits, op->overflow, &new_raw)) {
                results[i].is_nil = 1;
                results[i].raw = old_raw;
                continue;
            }
            bitfield_set_bits(e->value, op->offset, op->bits, new_raw);
            results[i].raw = new_raw; /* INCRBY returns the new value */
        }
    }
    if (created) {
        /* The key came into being, even if every byte is zero. */
        *changed_out = 1;
    } else if (e && (e->value_len != old_len ||
                     (old_len > 0 && memcmp(e->value, old_bytes, old_len) != 0))) {
        *changed_out = 1;
    }
    free(old_bytes);
    if (*changed_out) entry_touch(s, e);
    return 0;
}

int store_del(Store *s, const char *key) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    *pp = e->next;
    store_drop_entry(s, e);
    s->count--;
    return 1;
}

int store_rename(Store *s, const char *src, const char *dst,
                 int only_if_absent) {
    Entry **pp = NULL;
    Entry *e = store_find(s, src, &pp);
    if (!e) return 0;
    if (only_if_absent && store_find(s, dst, NULL)) return 0;
    char *nk = strdup(dst);
    if (!nk) return -1;
    /* Overwriting the destination deletes it first, whatever it
       held, and notes its tombstone, so a WATCH on it sees the
       change. */
    if (store_exists(s, dst)) store_del(s, dst);
    /* The source key is gone too: note its tombstone, so a WATCH
       taken while it existed (or a create-plus-delete round trip
       ending in a rename) still reads as a change. */
    store_tombstone_note(s, src);
    *pp = e->next;
    free(e->key);
    e->key = nk;
    /* Re-link under the new name: the hash is of the new key, so the
       bucket can change. The value, type, TTL and LRU clock move
       with the entry, as in Redis; only the version moves, so a
       WATCH on either name sees the change. The count is unchanged:
       one entry leaves its old bucket and enters the new one, and a
       deleted destination already decremented it. */
    unsigned long h = hash_key(dst);
    size_t idx = h % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    entry_touch(s, e);
    return 1;
}

/* Deep-copy one value, per type, for store_copy. Each returns a new
   heap value, or NULL on out of memory (the caller frees nothing on
   that path: the partial value is freed inside). A list keeps its
   circular-buffer shape (head, cap) so the copy costs no
   re-pushing; a set and a hash are rebuilt through set_add /
   hash_put, so their dicts are consistent with the arrays; a hash
   copy keeps each field's expiry, and a sorted set is rebuilt
   member by member through zset_put, so the skip list and its dict
   stay in step. A stream copy carries the entries, the top ID, the
   entries-added count and the max-deleted ID, but no consumer
   groups — as in Redis, COPY does not copy a stream's groups. */
static List *list_dup(const List *src) {
    List *l = calloc(1, sizeof(List));
    if (!l) return NULL;
    l->cap = src->cap;
    l->head = src->head;
    l->len = src->len;
    l->items = calloc(l->cap, sizeof(char *));
    if (!l->items) {
        free(l);
        return NULL;
    }
    for (size_t i = 0; i < l->cap; i++) {
        if (!src->items[i]) continue;
        l->items[i] = strdup(src->items[i]);
        if (!l->items[i]) {
            list_free(l);
            return NULL;
        }
    }
    return l;
}

static Set *set_dup(const Set *src) {
    Set *st = set_new();
    if (!st) return NULL;
    for (size_t i = 0; i < src->len; i++) {
        if (set_add(st, src->members[i]) < 0) {
            set_free(st);
            return NULL;
        }
    }
    return st;
}

static Hash *hash_dup(const Hash *src) {
    Hash *h = hash_new();
    if (!h) return NULL;
    for (size_t i = 0; i < src->len; i++) {
        /* clear_ttl = 0: a fresh hash_put leaves the field's expiry
           alone, and the copy below restores the source's. */
        if (hash_put(h, src->fields[i], src->values[i], 0, NULL) < 0) {
            hash_free(h);
            return NULL;
        }
        long long idx = hash_find(h, src->fields[i]);
        if (idx >= 0) h->field_expire[idx] = src->field_expire[i];
    }
    return h;
}

typedef struct {
    ZSet *dst;
    int failed;
} ZsetDupCtx;

static int zset_dup_one(const char *member, double score, void *arg) {
    ZsetDupCtx *ctx = arg;
    if (zset_put(ctx->dst, member, score) < 0) {
        ctx->failed = 1;
        return 1;
    }
    return 0;
}

static ZSet *zset_dup(const ZSet *src) {
    ZSet *z = zset_new();
    if (!z) return NULL;
    ZsetDupCtx ctx = {z, 0};
    zset_foreach(src, zset_dup_one, &ctx);
    if (ctx.failed) {
        zset_free(z);
        return NULL;
    }
    return z;
}

static Stream *stream_dup(const Stream *src) {
    Stream *st = stream_new();
    if (!st) return NULL;
    st->cap = src->cap;
    st->entries = calloc(st->cap ? st->cap : 1, sizeof(StreamEntry));
    if (!st->entries) {
        free(st);
        return NULL;
    }
    st->len = src->len;
    st->last_ms = src->last_ms;
    st->last_seq = src->last_seq;
    st->entries_added = src->entries_added;
    st->max_del_ms = src->max_del_ms;
    st->max_del_seq = src->max_del_seq;
    for (size_t i = 0; i < src->len; i++) {
        const StreamEntry *se = &src->entries[i];
        StreamEntry *de = &st->entries[i];
        de->ms = se->ms;
        de->seq = se->seq;
        de->nfields = se->nfields;
        de->cap = se->cap;
        de->fields = calloc(de->cap ? de->cap : 1, sizeof(char *));
        de->values = calloc(de->cap ? de->cap : 1, sizeof(char *));
        if (!de->fields || !de->values) {
            stream_free(st);
            return NULL;
        }
        for (size_t j = 0; j < se->nfields; j++) {
            de->fields[j] = strdup(se->fields[j]);
            de->values[j] = strdup(se->values[j]);
            if (!de->fields[j] || !de->values[j]) {
                stream_free(st);
                return NULL;
            }
        }
    }
    return st;
}

int store_copy(Store *s, const char *src, const char *dst, int replace) {
    Entry *e = store_find(s, src, NULL);
    if (!e) return 0;
    if (store_find(s, dst, NULL)) {
        if (!replace) return 0;
        /* Overwriting the destination deletes it first, whatever it
           held, and notes its tombstone, so a WATCH on it sees the
           change — the same order store_rename uses. */
        store_del(s, dst);
    }
    /* Deep-copy the value before touching the store, so an
       out-of-memory failure leaves the dataset exactly as it was. */
    Entry *ne = calloc(1, sizeof(Entry));
    if (!ne) return -1;
    ne->key = strdup(dst);
    if (!ne->key) {
        free(ne);
        return -1;
    }
    ne->type = e->type;
    ne->expire_at = e->expire_at;
    int oom = 0;
    switch (e->type) {
    case ENTRY_STRING:
        ne->value = malloc(e->value_len + 1);
        if (!ne->value) oom = 1;
        else {
            memcpy(ne->value, e->value, e->value_len);
            ne->value[e->value_len] = '\0';
            ne->value_len = e->value_len;
        }
        break;
    case ENTRY_LIST:
        ne->list = list_dup(e->list);
        if (!ne->list) oom = 1;
        break;
    case ENTRY_SET:
        ne->set = set_dup(e->set);
        if (!ne->set) oom = 1;
        break;
    case ENTRY_HASH:
        ne->hash = hash_dup(e->hash);
        if (!ne->hash) oom = 1;
        break;
    case ENTRY_ZSET:
        ne->zset = zset_dup(e->zset);
        if (!ne->zset) oom = 1;
        break;
    case ENTRY_STREAM:
        ne->stream = stream_dup(e->stream);
        if (!ne->stream) oom = 1;
        break;
    default:
        oom = 1;
        break;
    }
    if (oom) {
        entry_free(ne);
        return -1;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    unsigned long h = hash_key(dst);
    size_t idx = h % s->cap;
    ne->next = s->buckets[idx];
    s->buckets[idx] = ne;
    s->count++;
    entry_access(s, ne);
    /* A fresh version, so a WATCH on the destination sees the
       change; the source is untouched, so a WATCH on it does not. */
    entry_touch(s, ne);
    return 1;
}

int store_adopt(Store *s, Store *src, const char *src_key,
                const char *dst_key, long long expire_at,
                long long idle_ms) {
    Entry **pp = NULL;
    Entry *e = store_find(src, src_key, &pp);
    if (!e) return -2;
    char *nk = strdup(dst_key);
    if (!nk) return -1;
    /* Unlink from the scratch store first: from here on nothing can
       fail, so the entry is never in two stores or in none. */
    *pp = e->next;
    src->count--;
    /* Replacing the destination deletes it first, whatever it held,
       and notes its tombstone, so a WATCH on it sees the change —
       the same order store_copy and store_rename use. */
    if (store_exists(s, dst_key)) store_del(s, dst_key);
    free(e->key);
    e->key = nk;
    e->expire_at = expire_at;
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    unsigned long h = hash_key(dst_key);
    size_t idx = h % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    entry_access(s, e);
    if (idle_ms >= 0) e->last_access_ms = now_ms() - idle_ms;
    /* A fresh version, so a WATCH on the destination sees the
       change even when it replaced an identical value. */
    entry_touch(s, e);
    return 0;
}

int store_exists(Store *s, const char *key) {
    return store_find(s, key, NULL) != NULL;
}

int store_exists_peek(Store *s, const char *key) {
    /* Deliberately not store_find: that counts a keyspace lookup,
       fires the tracking hook, and purges expired entries, none of
       which an INFO report may do to the state it is reporting.
       Walk the bucket directly and judge expiry in place. */
    if (!s || s->cap == 0) return 0;
    long long now = now_ms();
    size_t idx = hash_key(key) % s->cap;
    for (Entry *e = s->buckets[idx]; e; e = e->next) {
        if (strcmp(e->key, key) != 0) continue;
        if (e->expire_at != -1 && now >= e->expire_at) return 0;
        if (e->type == ENTRY_HASH) {
            /* A hash whose fields have all expired is a missing
               key (store_find purges it on a real access); one
               live field is enough for the key to exist. */
            for (size_t i = 0; i < e->hash->len; i++)
                if (e->hash->field_expire[i] == -1 ||
                    now < e->hash->field_expire[i])
                    return 1;
            return 0;
        }
        return 1;
    }
    return 0;
}

int store_expire(Store *s, const char *key, long long expire_at) {
    return store_expire_cond(s, key, expire_at, HFIELD_EXPIRE_NONE);
}

int store_expire_cond(Store *s, const char *key, long long expire_at,
                      int cond) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    long long cur = e->expire_at;
    /* The NX / XX / GT / LT condition is checked first, against the
       current expiry: a key with no expiry counts as an infinite
       TTL, so GT never accepts it and LT always does — the same
       rule store_hexpire_field applies to a field with no expiry. */
    switch (cond) {
    case HFIELD_EXPIRE_NX:
        if (cur != -1) return 0;
        break;
    case HFIELD_EXPIRE_XX:
        if (cur == -1) return 0;
        break;
    case HFIELD_EXPIRE_GT:
        if (cur == -1 || expire_at <= cur) return 0;
        break;
    case HFIELD_EXPIRE_LT:
        if (cur != -1 && expire_at >= cur) return 0;
        break;
    default:
        break;
    }
    if (cur == expire_at) {
        /* The key already has exactly this expiry: nothing changes,
           so no WATCH invalidation, but the command still
           answers 1, as in Redis. */
        return 1;
    }
    e->expire_at = expire_at;
    entry_touch(s, e);
    return 1;
}

long long store_ttl_ms(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -2;
    if (e->expire_at == -1) return -1;
    long long rem = e->expire_at - now_ms();
    return rem < 0 ? -2 : rem;
}

size_t store_size(Store *s) {
    return s->count;
}

int store_foreach(Store *s, store_foreach_fn fn, void *arg) {
    for (size_t i = 0; i < s->cap; i++) {
        Entry *e = s->buckets[i];
        while (e) {
            Entry *next = e->next;
            if (!entry_expired(e) && fn(e, arg) != 0) return 1;
            e = next;
        }
    }
    return 0;
}

void store_flush(Store *s) {
    for (size_t i = 0; i < s->cap; i++) {
        Entry *e = s->buckets[i];
        while (e) {
            Entry *next = e->next;
            entry_free(e);
            e = next;
        }
        s->buckets[i] = NULL;
    }
    s->count = 0;
    /* Every key is gone at once, so every watch is dirty — even a
       watch on a key that did not exist, whose version reads 0
       before and after. The tombstones go too: the flush sequence
       already invalidates every watch. */
    store_tombstones_clear(s);
    s->flush_seq++;
    if (s->on_flush) s->on_flush(s->hook_arg);
}

unsigned long long store_key_version(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (e) return e->version;
    /* Gone — but a recent deletion still counts as a change, so a
       create-plus-delete round trip reads as a new version instead
       of 0 again. */
    return store_tombstone_version(s, key);
}

unsigned long long store_flush_seq(Store *s) {
    return s->flush_seq;
}

size_t store_expire_scan(Store *s, size_t sample_buckets) {
    size_t removed = 0;
    if (s->cap == 0) return 0;
    for (size_t n = 0; n < sample_buckets; n++) {
        size_t idx = (size_t)rand() % s->cap;
        Entry **pp = &s->buckets[idx];
        Entry *e = *pp;
        while (e) {
            Entry *next = e->next;
            if (entry_expired(e)) {
                *pp = next;
                store_drop_entry(s, e);
                s->count--;
                s->stat_expired_keys++;
                removed++;
            } else if (e->type == ENTRY_HASH &&
                       entry_purge_expired_fields(s, e, pp)) {
                /* The hash lost its last field to expiry: the key
                   is gone, so it counts as removed too. A purge
                   that leaves fields behind only bumps the version. */
                removed++;
            } else {
                pp = &e->next;
            }
            e = next;
        }
    }
    return removed;
}

/* Glob match supporting '*' and '?'. */
static int glob_match(const char *pat, const char *str) {
    while (*pat) {
        if (*pat == '*') {
            while (*pat == '*') pat++;
            if (!*pat) return 1;
            while (*str) {
                if (glob_match(pat, str)) return 1;
                str++;
            }
            return 0;
        }
        if (*pat == '?') {
            if (!*str) return 0;
            pat++;
            str++;
            continue;
        }
        if (*pat != *str) return 0;
        pat++;
        str++;
    }
    return *str == '\0';
}

size_t store_keys_matching(Store *s, const char *pattern, char ***keys_out) {
    *keys_out = NULL;
    size_t n = 0, cap = 0;
    char **keys = NULL;
    for (size_t i = 0; i < s->cap; i++) {
        Entry **pp = &s->buckets[i];
        Entry *e = *pp;
        while (e) {
            Entry *next = e->next;
            if (entry_expired(e)) {
                *pp = next;
                store_drop_entry(s, e);
                s->count--;
                s->stat_expired_keys++;
            } else if (e->type == ENTRY_HASH &&
                       entry_purge_expired_fields(s, e, pp)) {
                /* The hash lost its last field to expiry, so the
                   key is gone and matches nothing. */
            } else {
                if (glob_match(pattern, e->key)) {
                    if (n >= cap) {
                        cap = cap ? cap * 2 : 16;
                        char **nk = realloc(keys, cap * sizeof(char *));
                        if (!nk) goto done;
                        keys = nk;
                    }
                    keys[n] = strdup(e->key);
                    if (!keys[n]) goto done;
                    n++;
                }
                pp = &e->next;
            }
            e = next;
        }
    }
done:
    *keys_out = keys;
    return n;
}

/* One live key, uniformly at random, by reservoir sampling: walk
   the whole table once, keeping the n-th live key seen with
   probability 1/n, so the survivor is equally likely to be any
   live key however the keys fall across buckets (picking a random
   bucket first would favour keys in sparse buckets). The walk
   purges expired keys and hashes emptied by field expiry exactly
   as store_keys_matching does, so an expired key is never picked
   and a dataset of only expired keys answers as empty. That lazy
   purge is the only state it can move — the same one any read
   triggers — so the pick itself touches no version and stamps no
   access time, as with KEYS. */
int store_randomkey(Store *s, char **key_out) {
    *key_out = NULL;
    char *picked = NULL;
    size_t seen = 0;
    for (size_t i = 0; i < s->cap; i++) {
        Entry **pp = &s->buckets[i];
        Entry *e = *pp;
        while (e) {
            Entry *next = e->next;
            if (entry_expired(e)) {
                *pp = next;
                store_drop_entry(s, e);
                s->count--;
                s->stat_expired_keys++;
            } else if (e->type == ENTRY_HASH &&
                       entry_purge_expired_fields(s, e, pp)) {
                /* The hash lost its last field to expiry, so the
                   key is gone and cannot be picked. */
            } else {
                seen++;
                if ((size_t)rand() % seen == 0) {
                    char *copy = strdup(e->key);
                    if (!copy) {
                        free(picked);
                        return -2;
                    }
                    free(picked);
                    picked = copy;
                }
                pp = &e->next;
            }
            e = next;
        }
    }
    *key_out = picked;
    return 0;
}

/* Reverse every bit of v, the way Redis's dictScan reverses its
   cursor: the scan walks buckets in reverse-bit order, so a table
   that doubles mid-iteration still has every bucket visited exactly
   once. */
static unsigned long long rev_bits(unsigned long long v) {
    unsigned long long s = 8 * sizeof(v); /* bit size */
    unsigned long long mask = ~0ULL;
    while ((s >>= 1) > 0) {
        mask ^= (mask << s);
        v = ((v >> s) & mask) | ((v << s) & ~mask);
    }
    return v;
}

unsigned long long store_scan(Store *s, unsigned long long cursor,
                              const char *pattern, size_t count,
                              char ***keys_out, size_t *n_out) {
    *keys_out = NULL;
    *n_out = 0;
    size_t n = 0, cap = 0;
    char **keys = NULL;
    /* The table cannot resize during this call (single-threaded
       event loop), so the mask is fixed for the whole call; the
       next call re-reads it, which is what makes a resize between
       calls safe. */
    size_t m0 = s->cap - 1;
    unsigned long long v = cursor;
    do {
        Entry *e = s->buckets[(size_t)(v & m0)];
        while (e) {
            if (!entry_expired(e) && glob_match(pattern, e->key)) {
                if (n >= cap) {
                    cap = cap ? cap * 2 : 16;
                    char **nk = realloc(keys, cap * sizeof(char *));
                    if (!nk) goto done;
                    keys = nk;
                }
                keys[n] = strdup(e->key);
                if (!keys[n]) goto done;
                n++;
            }
            e = e->next;
        }
        /* Advance the cursor in reverse-bit order. Setting the bits
           above the table size first is what keeps the walk correct
           when the table has grown since the cursor was issued. */
        v |= ~((unsigned long long)m0);
        v = rev_bits(v);
        v++;
        v = rev_bits(v);
    } while (v != 0 && n < count);
done:
    *keys_out = keys;
    *n_out = n;
    return v;
}

size_t store_evict_lru(Store *s, size_t max_entries) {
    size_t evicted = 0;
    while (s->count > max_entries) {
        /* Redis-style approximate LRU: sample a few entries, evict the
           least recently used of the sample. */
        Entry *victim = NULL;
        Entry **victim_pp = NULL;
        for (int n = 0; n < 5; n++) {
            size_t idx = (size_t)rand() % s->cap;
            Entry *e = s->buckets[idx];
            if (e && (!victim || e->last_access < victim->last_access)) {
                victim = e;
                victim_pp = &s->buckets[idx];
            }
        }
        if (!victim) break; /* sampled only empty buckets; table is sparse */
        *victim_pp = victim->next;
        store_drop_entry(s, victim);
        s->count--;
        s->stat_evicted_keys++;
        evicted++;
    }
    return evicted;
}

/* ---------- lists ---------- */

int store_type(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type == ENTRY_LIST) return 2;
    if (e->type == ENTRY_SET) return 3;
    if (e->type == ENTRY_HASH) return 4;
    if (e->type == ENTRY_ZSET) return 5;
    if (e->type == ENTRY_STREAM) return 6;
    return 1;
}

const Entry *store_entry(Store *s, const char *key) {
    return store_find(s, key, NULL);
}

/* Bytes of one owned NUL-terminated string allocation. */
static unsigned long long mem_str(const char *str) {
    return str ? (unsigned long long)strlen(str) + 1 : 0;
}

/* MEMORY USAGE's accounting: the requested bytes of every
   allocation the key owns — the entry and its key string, the
   value's container struct and its capacity arrays (spare
   capacity included, it is allocated whether used or not), the
   index dicts set/hash/zset values carry (bucket arrays plus one
   entry per member/field, whose key strings are borrowed from
   the arrays and counted there, not twice), each skip-list node
   at its real allocated height, and a stream's entries, groups,
   consumers and pending list. What it does not count, stated in
   the README: allocator rounding/fragmentation (cinder uses libc
   malloc and tracks no per-allocation overhead), the shared
   keyspace bucket array, and tombstones — none of those belong
   to this key. Like store_entry it stamps no access, so asking
   does not make a cold key look hot or reset OBJECT IDLETIME.
   Returns -1 when the key is missing or expired. */
long long store_memory_usage(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -1;
    unsigned long long n = sizeof(Entry) + mem_str(e->key);
    switch (e->type) {
    case ENTRY_STRING:
        n += (unsigned long long)e->value_len + 1;
        break;
    case ENTRY_LIST: {
        List *l = e->list;
        n += sizeof(List) + (unsigned long long)l->cap * sizeof(char *);
        for (size_t i = 0; i < l->len; i++)
            n += mem_str(l->items[(l->head + i) % l->cap]);
        break;
    }
    case ENTRY_SET: {
        Set *set = e->set;
        n += sizeof(Set) + (unsigned long long)set->cap * sizeof(char *);
        for (size_t i = 0; i < set->len; i++) n += mem_str(set->members[i]);
        if (set->dict)
            n += sizeof(sdict) +
                 (unsigned long long)set->dict->cap * sizeof(sdictEntry *) +
                 (unsigned long long)set->dict->count * sizeof(sdictEntry);
        break;
    }
    case ENTRY_HASH: {
        Hash *h = e->hash;
        n += sizeof(Hash) +
             (unsigned long long)h->cap * (2 * sizeof(char *) +
                                           sizeof(long long));
        for (size_t i = 0; i < h->len; i++)
            n += mem_str(h->fields[i]) + mem_str(h->values[i]);
        if (h->dict)
            n += sizeof(hdict) +
                 (unsigned long long)h->dict->cap * sizeof(hdictEntry *) +
                 (unsigned long long)h->dict->count * sizeof(hdictEntry);
        break;
    }
    case ENTRY_ZSET: {
        ZSet *z = e->zset;
        n += sizeof(ZSet);
        if (z->sl) {
            n += sizeof(zsl);
            for (zslNode *node = z->sl->header; node;
                 node = node->level[0].forward)
                n += sizeof(zslNode) +
                     (unsigned long long)node->nlevel * sizeof(zslLevel) +
                     mem_str(node->member);
        }
        if (z->dict)
            n += sizeof(zdict) +
                 (unsigned long long)z->dict->cap * sizeof(zdictEntry *) +
                 (unsigned long long)z->dict->count * sizeof(zdictEntry);
        break;
    }
    case ENTRY_STREAM: {
        Stream *st = e->stream;
        n += sizeof(Stream) +
             (unsigned long long)st->cap * sizeof(StreamEntry);
        for (size_t i = 0; i < st->len; i++) {
            StreamEntry *en = &st->entries[i];
            n += (unsigned long long)en->cap * 2 * sizeof(char *);
            for (size_t j = 0; j < en->nfields; j++)
                n += mem_str(en->fields[j]) + mem_str(en->values[j]);
        }
        n += (unsigned long long)st->cap_groups * sizeof(StreamGroup);
        for (size_t i = 0; i < st->ngroups; i++) {
            StreamGroup *g = &st->groups[i];
            n += mem_str(g->name) +
                 (unsigned long long)g->cap_consumers *
                     sizeof(StreamConsumer) +
                 (unsigned long long)g->cap_pel * sizeof(StreamPending);
            for (size_t j = 0; j < g->nconsumers; j++)
                n += mem_str(g->consumers[j].name);
            for (size_t j = 0; j < g->npel; j++)
                n += mem_str(g->pel[j].consumer);
        }
        break;
    }
    }
    return n > (unsigned long long)LLONG_MAX ? LLONG_MAX : (long long)n;
}

/* Push onto an existing list, or create the list when the key is missing. */
static long long store_list_push(Store *s, const char *key, const char *elem,
                                 int at_head) {
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_LIST) return -1;
        if (!(at_head ? list_push_head(e->list, elem)
                      : list_push_tail(e->list, elem)))
            return -2;
        entry_access(s, e);
        entry_touch(s, e);
        return (long long)e->list->len;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    e->list = list_new();
    if (!e->key || !e->list) {
        entry_free(e);
        return -2;
    }
    e->type = ENTRY_LIST;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    if (!(at_head ? list_push_head(e->list, elem)
                  : list_push_tail(e->list, elem))) {
        entry_free(e);
        return -2;
    }
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return 1;
}

long long store_lpush(Store *s, const char *key, const char *elem) {
    return store_list_push(s, key, elem, 1);
}

long long store_rpush(Store *s, const char *key, const char *elem) {
    return store_list_push(s, key, elem, 0);
}

static char *store_list_pop(Store *s, const char *key, int *wrongtype,
                            int from_head) {
    if (wrongtype) *wrongtype = 0;
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return NULL;
    if (e->type != ENTRY_LIST) {
        if (wrongtype) *wrongtype = 1;
        return NULL;
    }
    char *el = from_head ? list_pop_head(e->list) : list_pop_tail(e->list);
    if (!el) return NULL;
    if (e->list->len == 0) {
        /* A list emptied by popping is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return el;
}

char *store_lpop(Store *s, const char *key, int *wrongtype) {
    return store_list_pop(s, key, wrongtype, 1);
}

char *store_rpop(Store *s, const char *key, int *wrongtype) {
    return store_list_pop(s, key, wrongtype, 0);
}

static int store_list_pop_count(Store *s, const char *key,
                                long long count, int from_head,
                                char ***out, size_t *n_out) {
    *out = NULL;
    *n_out = 0;
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_LIST) return -1;
    /* count >= 0 (the caller rejects a negative one); cap it at
       the list length so a huge count allocates only what pops. */
    size_t n = (unsigned long long)count < (unsigned long long)e->list->len
                   ? (size_t)count
                   : e->list->len;
    if (n == 0) return 0;
    char **elems = malloc(n * sizeof(char *));
    if (!elems) return -2;
    for (size_t i = 0; i < n; i++)
        elems[i] = from_head ? list_pop_head(e->list)
                             : list_pop_tail(e->list);
    if (e->list->len == 0) {
        /* A list emptied by popping is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    *out = elems;
    *n_out = n;
    return 0;
}

int store_lpop_count(Store *s, const char *key, long long count,
                     char ***out, size_t *n_out) {
    return store_list_pop_count(s, key, count, 1, out, n_out);
}

int store_rpop_count(Store *s, const char *key, long long count,
                     char ***out, size_t *n_out) {
    return store_list_pop_count(s, key, count, 0, out, n_out);
}

long long store_llen(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_LIST) return -1;
    entry_access(s, e);
    return (long long)e->list->len;
}

int store_lrange(Store *s, const char *key, long long start, long long stop,
                 char ***out, size_t *n_out) {
    *out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_LIST) return -1;
    entry_access(s, e);
    List *l = e->list;
    long long len = (long long)l->len;
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop || start >= len) return 0;
    size_t n = (size_t)(stop - start + 1);
    char **res = malloc(n * sizeof(char *));
    if (!res) return -2;
    for (size_t i = 0; i < n; i++) {
        res[i] = strdup(l->items[(l->head + (size_t)start + i) % l->cap]);
        if (!res[i]) {
            for (size_t j = 0; j < i; j++) free(res[j]);
            free(res);
            return -2;
        }
    }
    *out = res;
    *n_out = n;
    return 0;
}

/* Re-lay a circular list out from index 0, keeping the capacity: the
   middle-insert in store_linsert shifts pointers with memmove, which
   only works on a linear layout. */
static int list_linearize(List *l) {
    if (l->head == 0) return 1;
    char **ni = calloc(l->cap, sizeof(char *));
    if (!ni) return 0;
    for (size_t i = 0; i < l->len; i++)
        ni[i] = l->items[(l->head + i) % l->cap];
    free(l->items);
    l->items = ni;
    l->head = 0;
    return 1;
}

int store_lindex(Store *s, const char *key, long long index, char **out) {
    *out = NULL;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_LIST) return -1;
    entry_access(s, e);
    List *l = e->list;
    long long len = (long long)l->len;
    if (index < 0) index += len;
    if (index < 0 || index >= len) return 0;
    *out = strdup(l->items[(l->head + (size_t)index) % l->cap]);
    return *out ? 0 : -2;
}

int store_lset(Store *s, const char *key, long long index, const char *elem) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_LIST) return -1;
    List *l = e->list;
    long long len = (long long)l->len;
    if (index < 0) index += len;
    if (index < 0 || index >= len) return -4;
    size_t pos = (l->head + (size_t)index) % l->cap;
    if (strcmp(l->items[pos], elem) == 0) return 1; /* no-op: same value */
    char *ne = strdup(elem);
    if (!ne) return -2;
    free(l->items[pos]);
    l->items[pos] = ne;
    entry_access(s, e);
    entry_touch(s, e);
    return 0;
}

long long store_linsert(Store *s, const char *key, int before,
                        const char *pivot, const char *elem) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -1;
    if (e->type != ENTRY_LIST) return -2;
    List *l = e->list;
    size_t pos = l->len; /* stays len when the pivot is absent */
    for (size_t i = 0; i < l->len; i++) {
        if (strcmp(l->items[(l->head + i) % l->cap], pivot) == 0) {
            pos = i;
            break;
        }
    }
    if (pos == l->len) return 0;
    if (!before) pos++; /* insert after the pivot */
    char *ne = strdup(elem);
    if (!ne) return -3;
    if (l->len == l->cap && !list_grow(l)) {
        free(ne);
        return -3;
    }
    if (!list_linearize(l)) {
        free(ne);
        return -3;
    }
    memmove(&l->items[pos + 1], &l->items[pos],
            (l->len - pos) * sizeof(char *));
    l->items[pos] = ne;
    l->len++;
    entry_access(s, e);
    entry_touch(s, e);
    return (long long)l->len;
}

/* Push onto an existing list only: a missing key is a no-op, as in
   Redis. Returns the new length, 0 when the key is missing,
   -1 = wrong type, -2 = out of memory. */
static long long store_list_pushx(Store *s, const char *key, const char *elem,
                                  int at_head) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_LIST) return -1;
    if (!(at_head ? list_push_head(e->list, elem)
                  : list_push_tail(e->list, elem)))
        return -2;
    entry_access(s, e);
    entry_touch(s, e);
    return (long long)e->list->len;
}

long long store_lpushx(Store *s, const char *key, const char *elem) {
    return store_list_pushx(s, key, elem, 1);
}

long long store_rpushx(Store *s, const char *key, const char *elem) {
    return store_list_pushx(s, key, elem, 0);
}

/* Keep only the elements from start to stop inclusive, negative
   indexes count from the end, as in Redis. An empty range deletes
   the key. Preserves the key's TTL. Returns 0 when the key existed
   (trimmed, or deleted by an empty range), 1 when the key is
   missing, -1 = wrong type, -2 = out of memory. */
int store_ltrim(Store *s, const char *key, long long start, long long stop) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 1;
    if (e->type != ENTRY_LIST) return -1;
    List *l = e->list;
    long long len = (long long)l->len;
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop || start >= len) {
        /* Empty range: the key is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
        return 0;
    }
    size_t keep = (size_t)(stop - start + 1);
    if (keep == l->len) {
        entry_access(s, e);
        entry_touch(s, e);
        return 0;
    }
    if (!list_linearize(l)) return -2;
    for (size_t i = 0; i < (size_t)start; i++) free(l->items[i]);
    for (size_t i = (size_t)stop + 1; i < l->len; i++) free(l->items[i]);
    if (start > 0)
        memmove(l->items, &l->items[start], keep * sizeof(char *));
    l->len = keep;
    l->head = 0;
    entry_access(s, e);
    entry_touch(s, e);
    return 0;
}

int store_lpos(Store *s, const char *key, const char *elem,
               long long rank, long long count, long long maxlen,
               long long **out, size_t *n_out) {
    *out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_LIST) return -1;
    entry_access(s, e);
    List *l = e->list;
    if (l->len == 0) return 0;
    /* count -1 (no COUNT) collects one index, 0 collects them
       all, a positive count caps the collection; never allocate
       for more indexes than the list has elements. */
    size_t cap = l->len;
    if (count == -1) cap = 1;
    else if (count > 0 && (unsigned long long)count < (unsigned long long)cap)
        cap = (size_t)count;
    long long *res = malloc(cap * sizeof(long long));
    if (!res) return -2;
    /* Examine at most maxlen elements from the search end (the
       head for a positive rank, the tail for a negative one);
       maxlen 0, or one past the end, examines the whole list. */
    size_t examine = l->len;
    if (maxlen > 0 && (unsigned long long)maxlen < (unsigned long long)examine)
        examine = (size_t)maxlen;
    /* Matches to skip before the rank-th one. The magnitude is
       taken unsigned so rank LLONG_MIN cannot overflow. */
    unsigned long long skip = rank > 0
        ? (unsigned long long)rank - 1
        : (unsigned long long)(-(rank + 1));
    size_t n = 0;
    for (size_t i = 0; i < examine && n < cap; i++) {
        size_t idx = rank > 0 ? i : l->len - 1 - i;
        if (strcmp(l->items[(l->head + idx) % l->cap], elem) != 0)
            continue;
        if (skip > 0) {
            skip--;
            continue;
        }
        res[n++] = (long long)idx;
    }
    if (n == 0) {
        free(res);
        return 0;
    }
    *out = res;
    *n_out = n;
    return 0;
}

long long store_lrem(Store *s, const char *key, long long count,
                     const char *elem) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_LIST) return -1;
    List *l = e->list;
    /* How many matches to remove, and (for a negative count) how
       many head-side matches to keep so the removals come off the
       tail. The magnitude is taken unsigned so count LLONG_MIN
       cannot overflow; a magnitude past the match count removes
       every match. */
    unsigned long long want;
    unsigned long long keep_matches = 0;
    if (count == 0) {
        want = (unsigned long long)l->len;
    } else if (count > 0) {
        want = (unsigned long long)count;
    } else {
        want = (unsigned long long)(-(count + 1)) + 1;
        unsigned long long matches = 0;
        for (size_t i = 0; i < l->len; i++)
            if (strcmp(l->items[(l->head + i) % l->cap], elem) == 0)
                matches++;
        if (want < matches) keep_matches = matches - want;
    }
    /* Compact in place in logical order: the write slot never
       passes the read slot, so a survivor is only ever moved into
       a slot that has already been read, and the circular layout
       (head offset included) survives untouched. No allocation,
       so there is no out-of-memory path. */
    size_t write = 0;
    unsigned long long removed = 0;
    for (size_t i = 0; i < l->len; i++) {
        char *item = l->items[(l->head + i) % l->cap];
        if (strcmp(item, elem) == 0 && removed < want) {
            if (keep_matches > 0) {
                keep_matches--;
            } else {
                free(item);
                removed++;
                continue;
            }
        }
        if (write != i)
            l->items[(l->head + write) % l->cap] = item;
        write++;
    }
    if (removed == 0) return 0; /* no change: touch nothing */
    l->len = write;
    if (l->len == 0) {
        /* A list emptied by removal is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return (long long)removed;
}

/* Move one element from source to dest, as in Redis: from_head picks
   the head (LEFT) or the tail (RIGHT) of the source, to_head the
   head or tail of the destination. The source is deleted when
   emptied; the destination keeps its TTL, a new destination key has
   none; the source keeps its TTL. Returns 1 on success (*out is a
   malloc'd copy of the moved element), 0 when the source is missing
   or empty, -1 = wrong type on either key, -2 = out of memory. */
int store_lmove(Store *s, const char *source, const char *dest,
                int from_head, int to_head, char **out) {
    *out = NULL;
    Entry *se = store_find(s, source, NULL);
    if (!se) return 0;
    if (se->type != ENTRY_LIST) return -1;
    List *sl = se->list;
    if (sl->len == 0) return 0;
    /* Copy the element, then push the copy onto the destination
       first: the destination is created when missing, and a
       wrong-type destination errors before the source is touched.
       The copy is ours to hand back, so a grow of the source list
       during the push cannot leave *out dangling. */
    char *el = strdup(sl->items[(sl->head + (from_head ? 0 : sl->len - 1))
                                % sl->cap]);
    if (!el) return -2;
    long long n = to_head ? store_lpush(s, dest, el)
                          : store_rpush(s, dest, el);
    if (n < 0) {
        free(el);
        return (int)n; /* -1 wrong type, -2 out of memory */
    }
    /* The push succeeded: now take the element off the source. When
       source and destination are the same key this is a rotation. */
    int wrongtype = 0;
    char *moved = from_head ? store_lpop(s, source, &wrongtype)
                            : store_rpop(s, source, &wrongtype);
    if (!moved) {
        /* Unreachable: the source was a non-empty list above, and
           the destination push only added to it (same key or not). */
        free(el);
        return -2;
    }
    free(moved);
    *out = el;
    return 1;
}

/* ---------- sets ---------- */

long long store_sadd(Store *s, const char *key, const char *member) {
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_SET) return -1;
        int rc = set_add(e->set, member);
        if (rc < 0) return -2;
        if (rc) {
            entry_access(s, e);
            entry_touch(s, e);
        }
        return rc;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    e->set = set_new();
    if (!e->key || !e->set) {
        entry_free(e);
        return -2;
    }
    e->type = ENTRY_SET;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    if (set_add(e->set, member) < 0) {
        entry_free(e);
        return -2;
    }
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return 1;
}

long long store_srem(Store *s, const char *key, const char *member) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_SET) return -1;
    if (!set_remove(e->set, member)) return 0;
    if (e->set->len == 0) {
        /* A set emptied by removing is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return 1;
}

int store_smove(Store *s, const char *source, const char *dest,
                const char *member) {
    Entry *se = store_find(s, source, NULL);
    /* A missing source answers 0 before the destination is even
       looked at, as in Redis, so a wrong-type destination is not
       an error when there is nothing to move. */
    if (!se) return 0;
    if (se->type != ENTRY_SET) return -1;
    Entry *de = store_find(s, dest, NULL);
    if (de && de->type != ENTRY_SET) return -1;
    if (set_find(se->set, member) < 0) return 0;
    if (strcmp(source, dest) == 0) return 2;
    /* Add to the destination first, as in store_lmove: creating it
       (or growing it) is the step that can fail, and a failure
       leaves the source untouched. The destination may already
       hold the member; store_sadd then changes nothing there and
       does not touch its version, which is right, since only the
       source changed. */
    long long added = store_sadd(s, dest, member);
    if (added < 0) return (int)added; /* -1 unreachable, -2 out of memory */
    long long removed = store_srem(s, source, member);
    if (removed != 1) {
        /* Unreachable: the member was in the source above, and the
           destination add cannot remove it from a different key. */
        return -2;
    }
    return 1;
}

int store_sismember(Store *s, const char *key, const char *member) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_SET) return -1;
    entry_access(s, e);
    return set_find(e->set, member) >= 0 ? 1 : 0;
}

long long store_scard(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_SET) return -1;
    entry_access(s, e);
    return (long long)e->set->len;
}

int store_smembers(Store *s, const char *key, char ***out, size_t *n_out) {
    *out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_SET) return -1;
    entry_access(s, e);
    Set *st = e->set;
    if (st->len == 0) return 0;
    char **res = malloc(st->len * sizeof(char *));
    if (!res) return -2;
    for (size_t i = 0; i < st->len; i++) {
        res[i] = strdup(st->members[i]);
        if (!res[i]) {
            for (size_t j = 0; j < i; j++) free(res[j]);
            free(res);
            return -2;
        }
    }
    *out = res;
    *n_out = st->len;
    return 0;
}

/* `count` random members: count > 0 returns distinct members (at most
   the whole set), count < 0 returns -count members sampled with
   replacement, count == 0 returns none. Distinct sampling is a
   partial Fisher-Yates shuffle over an array of indexes into the
   set's member array, so no member comes back twice and no retry
   loop is needed; the member array is directly indexable, unlike a
   skip list, so no rank lookup is involved. */
int store_srandmember(Store *s, const char *key, long long count,
                      char ***members_out, size_t *n_out) {
    *members_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_SET) return -1;
    entry_access(s, e);
    Set *st = e->set;
    if (count == 0 || st->len == 0) return 0;
    size_t n;
    int with_replacement = count < 0;
    if (with_replacement) {
        /* -count, computed in unsigned arithmetic so LLONG_MIN does
           not overflow; a huge count just fails the allocation
           below and answers out of memory. */
        unsigned long long want = (unsigned long long)(-(count + 1)) + 1;
        n = want > (unsigned long long)SIZE_MAX ? SIZE_MAX : (size_t)want;
    } else {
        n = (size_t)count < st->len ? (size_t)count : st->len;
    }
    char **members = malloc(n * sizeof(char *));
    if (!members) return -2;
    if (with_replacement) {
        for (size_t i = 0; i < n; i++) {
            members[i] = strdup(st->members[(size_t)rand() % st->len]);
            if (!members[i]) {
                for (size_t j = 0; j < i; j++) free(members[j]);
                free(members);
                return -2;
            }
        }
    } else {
        size_t *idx = malloc(st->len * sizeof(size_t));
        if (!idx) {
            free(members);
            return -2;
        }
        for (size_t i = 0; i < st->len; i++) idx[i] = i;
        for (size_t i = 0; i < n; i++) {
            size_t j = i + (size_t)rand() % (st->len - i);
            size_t tmp = idx[i];
            idx[i] = idx[j];
            idx[j] = tmp;
            members[i] = strdup(st->members[idx[i]]);
            if (!members[i]) {
                for (size_t k = 0; k < i; k++) free(members[k]);
                free(members);
                free(idx);
                return -2;
            }
        }
        free(idx);
    }
    *members_out = members;
    *n_out = n;
    return 0;
}

/* Remove `count` random members: count == 0 removes nothing, count
   past the end pops the whole set. The members are picked by a
   partial Fisher-Yates shuffle over indexes into the set's member
   array, the same distinct sampling `store_srandmember` uses, and
   only then removed by name, so an out-of-memory failure while
   picking leaves the set untouched. Removing by name is one O(1)
   dict lookup each, and the swap-last-into-the-hole removal keeps
   the dict in step, as in `set_remove`. */
int store_spop(Store *s, const char *key, long long count,
               char ***members_out, size_t *n_out) {
    *members_out = NULL;
    *n_out = 0;
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_SET) return -1;
    Set *st = e->set;
    if (count <= 0 || st->len == 0) return 0;
    size_t n = (size_t)count < st->len ? (size_t)count : st->len;
    size_t *idx = malloc(st->len * sizeof(size_t));
    if (!idx) return -2;
    for (size_t i = 0; i < st->len; i++) idx[i] = i;
    for (size_t i = 0; i < n; i++) {
        size_t j = i + (size_t)rand() % (st->len - i);
        size_t tmp = idx[i];
        idx[i] = idx[j];
        idx[j] = tmp;
    }
    char **members = malloc(n * sizeof(char *));
    if (!members) {
        free(idx);
        return -2;
    }
    for (size_t i = 0; i < n; i++) {
        members[i] = strdup(st->members[idx[i]]);
        if (!members[i]) {
            for (size_t k = 0; k < i; k++) free(members[k]);
            free(members);
            free(idx);
            return -2;
        }
    }
    free(idx);
    for (size_t i = 0; i < n; i++) set_remove(st, members[i]);
    if (st->len == 0) {
        /* A set emptied by popping is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    *members_out = members;
    *n_out = n;
    return 0;
}

int store_sscan(Store *s, const char *key, unsigned long long cursor,
                const char *pattern, size_t count, char ***out,
                size_t *n_out, unsigned long long *next_out) {
    *out = NULL;
    *n_out = 0;
    *next_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_SET) return -1;
    entry_access(s, e);
    Set *st = e->set;
    if (count == 0 || cursor >= st->len) return 0;
    char **res = NULL;
    size_t n = 0, cap = 0;
    size_t i = (size_t)cursor;
    while (i < st->len) {
        if (glob_match(pattern, st->members[i])) {
            if (n + 1 > cap) {
                size_t ncap = cap ? cap * 2 : 16;
                char **nres = realloc(res, ncap * sizeof(char *));
                if (!nres) {
                    for (size_t j = 0; j < n; j++) free(res[j]);
                    free(res);
                    return -2;
                }
                res = nres;
                cap = ncap;
            }
            res[n] = strdup(st->members[i]);
            if (!res[n]) {
                for (size_t j = 0; j < n; j++) free(res[j]);
                free(res);
                return -2;
            }
            n++;
            if (n >= count) {
                i++;
                break;
            }
        }
        i++;
    }
    *out = res;
    *n_out = n;
    *next_out = (i >= st->len) ? 0 : (unsigned long long)i;
    return 0;
}

/* ---------- hashes ---------- */

long long store_hset(Store *s, const char *key, const char *field,
                     const char *value) {
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_HASH) return -1;
        /* hash_put reports whether the stored state moved, so one
           field-dict lookup answers both the write and the
           no-op check: a field set to the value it already holds
           changes nothing, so it does not touch the version; a new
           field, a changed value, or an overwritten field whose
           expiry is cleared by the write does. */
        int changed = 0;
        int rc = hash_put(e->hash, field, value, 1, &changed);
        if (rc < 0) return -2;
        if (changed) {
            entry_access(s, e);
            entry_touch(s, e);
        }
        return rc;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    e->hash = hash_new();
    if (!e->key || !e->hash) {
        entry_free(e);
        return -2;
    }
    e->type = ENTRY_HASH;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    if (hash_put(e->hash, field, value, 1, NULL) < 0) {
        entry_free(e);
        return -2;
    }
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return 1;
}

char *store_hget(Store *s, const char *key, const char *field) {
    Entry *e = store_find(s, key, NULL);
    if (!e || e->type != ENTRY_HASH) return NULL;
    entry_access(s, e);
    long long idx = hash_find(e->hash, field);
    if (idx < 0) return NULL;
    return strdup(e->hash->values[idx]);
}

long long store_hdel(Store *s, const char *key, const char *field) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_HASH) return -1;
    if (!hash_remove(e->hash, field)) return 0;
    if (e->hash->len == 0) {
        /* A hash emptied by removing is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return 1;
}

int store_hexists(Store *s, const char *key, const char *field) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_HASH) return -1;
    entry_access(s, e);
    return hash_find(e->hash, field) >= 0 ? 1 : 0;
}

long long store_hlen(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_HASH) return -1;
    entry_access(s, e);
    return (long long)e->hash->len;
}

long long store_hstrlen(Store *s, const char *key, const char *field) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_HASH) return -1;
    entry_access(s, e);
    long long idx = hash_find(e->hash, field);
    if (idx < 0) return 0;
    return (long long)strlen(e->hash->values[idx]);
}

int store_hgetall(Store *s, const char *key, char ***out, size_t *n_out) {
    *out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_HASH) return -1;
    entry_access(s, e);
    Hash *h = e->hash;
    if (h->len == 0) return 0;
    char **res = malloc(h->len * 2 * sizeof(char *));
    if (!res) return -2;
    for (size_t i = 0; i < h->len; i++) {
        res[2 * i] = strdup(h->fields[i]);
        res[2 * i + 1] = strdup(h->values[i]);
        if (!res[2 * i] || !res[2 * i + 1]) {
            for (size_t j = 0; j <= 2 * i + 1; j++) free(res[j]);
            free(res);
            return -2;
        }
    }
    *out = res;
    *n_out = h->len * 2;
    return 0;
}

/* `count` random fields, the hash twin of `store_srandmember`:
   count > 0 returns distinct fields (at most the whole hash),
   count < 0 returns -count fields sampled with replacement,
   count == 0 returns none. Distinct sampling is a partial
   Fisher-Yates shuffle over indexes into the hash's field array,
   which is directly indexable like a set's member array, so no
   field comes back twice and no retry loop is needed. With
   `withvalues` each picked field is followed by its value, the
   flat layout HGETALL returns. Expired fields are already gone:
   store_find purges them before this runs. */
int store_hrandfield(Store *s, const char *key, long long count,
                     int withvalues, char ***out, size_t *n_out) {
    *out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_HASH) return -1;
    entry_access(s, e);
    Hash *h = e->hash;
    if (count == 0 || h->len == 0) return 0;
    size_t n;
    int with_replacement = count < 0;
    if (with_replacement) {
        /* -count, computed in unsigned arithmetic so LLONG_MIN does
           not overflow; a huge count just fails the allocation
           below and answers out of memory. */
        unsigned long long want = (unsigned long long)(-(count + 1)) + 1;
        n = want > (unsigned long long)SIZE_MAX ? SIZE_MAX : (size_t)want;
    } else {
        n = (size_t)count < h->len ? (size_t)count : h->len;
    }
    size_t stride = withvalues ? 2 : 1;
    if (n > SIZE_MAX / stride) return -2;
    char **res = malloc(n * stride * sizeof(char *));
    if (!res) return -2;
    size_t filled = 0;
    if (with_replacement) {
        for (size_t i = 0; i < n; i++) {
            size_t idx = (size_t)rand() % h->len;
            res[filled] = strdup(h->fields[idx]);
            if (!res[filled]) goto oom;
            filled++;
            if (withvalues) {
                res[filled] = strdup(h->values[idx]);
                if (!res[filled]) goto oom;
                filled++;
            }
        }
    } else {
        size_t *idx = malloc(h->len * sizeof(size_t));
        if (!idx) {
            free(res);
            return -2;
        }
        for (size_t i = 0; i < h->len; i++) idx[i] = i;
        for (size_t i = 0; i < n; i++) {
            size_t j = i + (size_t)rand() % (h->len - i);
            size_t tmp = idx[i];
            idx[i] = idx[j];
            idx[j] = tmp;
            res[filled] = strdup(h->fields[idx[i]]);
            if (!res[filled]) {
                free(idx);
                goto oom;
            }
            filled++;
            if (withvalues) {
                res[filled] = strdup(h->values[idx[i]]);
                if (!res[filled]) {
                    free(idx);
                    goto oom;
                }
                filled++;
            }
        }
        free(idx);
    }
    *out = res;
    *n_out = filled;
    return 0;
oom:
    for (size_t i = 0; i < filled; i++) free(res[i]);
    free(res);
    return -2;
}

int store_hincrby(Store *s, const char *key, const char *field,
                  long long delta, long long *out) {
    Entry *e = store_find(s, key, NULL);
    if (e && e->type != ENTRY_HASH) return -1;
    long long v = 0;
    int have_field = 0;
    if (e) {
        long long idx = hash_find(e->hash, field);
        if (idx >= 0) {
            have_field = 1;
            if (!parse_ll(e->hash->values[idx], &v)) return -2;
            if (delta == 0) {
                /* A zero increment on an existing field changes
                   nothing, so it does not touch the version. */
                *out = v;
                return 2;
            }
            long long nv;
            if (__builtin_add_overflow(v, delta, &nv)) return -3;
            v = nv;
        } else {
            v = delta;
        }
    } else {
        v = delta;
    }
    char vbuf[32];
    snprintf(vbuf, sizeof(vbuf), "%lld", v);
    if (!e) {
        if (store_hset(s, key, field, vbuf) < 0) return -4;
        *out = v;
        return 1;
    }
    if (hash_put(e->hash, field, vbuf, 0, NULL) < 0) return -4;
    entry_access(s, e);
    entry_touch(s, e);
    *out = v;
    return have_field ? 0 : 1;
}

int store_hincrbyfloat(Store *s, const char *key, const char *field,
                       double delta, double *out) {
    Entry *e = store_find(s, key, NULL);
    if (e && e->type != ENTRY_HASH) return -1;
    double v = 0;
    int have_field = 0;
    if (e) {
        long long idx = hash_find(e->hash, field);
        if (idx >= 0) {
            have_field = 1;
            if (!parse_double(e->hash->values[idx], &v)) return -2;
            if (delta == 0) {
                /* A zero increment on an existing field changes
                   nothing, so it does not touch the version. */
                *out = v;
                return 2;
            }
            v += delta;
            if (isnan(v) || isinf(v)) return -3;
            /* -0.0 prints as "-0" with %.17g; Redis answers "0". */
            if (v == 0) v = 0;
        } else {
            v = delta;
            if (isnan(v) || isinf(v)) return -3;
            if (v == 0) v = 0;
        }
    } else {
        v = delta;
        if (isnan(v) || isinf(v)) return -3;
        if (v == 0) v = 0;
    }
    char vbuf[32];
    snprintf(vbuf, sizeof(vbuf), "%.17g", v);
    if (!e) {
        if (store_hset(s, key, field, vbuf) < 0) return -4;
        *out = v;
        return 1;
    }
    if (hash_put(e->hash, field, vbuf, 0, NULL) < 0) return -4;
    entry_access(s, e);
    entry_touch(s, e);
    *out = v;
    return have_field ? 0 : 1;
}

int store_hscan(Store *s, const char *key, unsigned long long cursor,
                const char *pattern, size_t count, char ***out,
                size_t *n_out, unsigned long long *next_out) {
    *out = NULL;
    *n_out = 0;
    *next_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_HASH) return -1;
    entry_access(s, e);
    Hash *h = e->hash;
    if (count == 0 || cursor >= h->len) return 0;
    char **res = NULL;
    size_t n = 0, cap = 0;
    size_t i = (size_t)cursor;
    while (i < h->len) {
        if (glob_match(pattern, h->fields[i])) {
            if (n + 2 > cap) {
                size_t ncap = cap ? cap * 2 : 16;
                char **nres = realloc(res, ncap * sizeof(char *));
                if (!nres) {
                    for (size_t j = 0; j < n; j++) free(res[j]);
                    free(res);
                    return -2;
                }
                res = nres;
                cap = ncap;
            }
            res[n] = strdup(h->fields[i]);
            res[n + 1] = strdup(h->values[i]);
            if (!res[n] || !res[n + 1]) {
                free(res[n]);
                free(res[n + 1]);
                for (size_t j = 0; j < n; j++) free(res[j]);
                free(res);
                return -2;
            }
            n += 2;
            if (n / 2 >= count) {
                i++;
                break;
            }
        }
        i++;
    }
    *out = res;
    *n_out = n;
    *next_out = (i >= h->len) ? 0 : (unsigned long long)i;
    return 0;
}

/* ---------- hash field TTLs ---------- */

int store_hexpire_field(Store *s, const char *key, const char *field,
                        long long expire_at, int cond) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return -2;
    if (e->type != ENTRY_HASH) return -1;
    long long idx = hash_find(e->hash, field);
    if (idx < 0) return -2;
    long long cur = e->hash->field_expire[idx];
    /* The NX / XX / GT / LT condition is checked first, against the
       current expiry: a field with no expiry counts as an infinite
       TTL, so GT never accepts it and LT always does. */
    switch (cond) {
    case HFIELD_EXPIRE_NX:
        if (cur != -1) return 0;
        break;
    case HFIELD_EXPIRE_XX:
        if (cur == -1) return 0;
        break;
    case HFIELD_EXPIRE_GT:
        if (cur == -1 || expire_at <= cur) return 0;
        break;
    case HFIELD_EXPIRE_LT:
        if (cur != -1 && expire_at >= cur) return 0;
        break;
    default:
        break;
    }
    if (expire_at <= now_ms()) {
        /* An expiry in the past deletes the field at once, as in
           Redis (HEXPIRE with 0, HEXPIREAT with a past time). */
        hash_remove(e->hash, field);
        if (e->hash->len == 0) {
            *pp = e->next;
            store_drop_entry(s, e);
            s->count--;
        } else {
            entry_access(s, e);
            entry_touch(s, e);
        }
        return 2;
    }
    if (cur == expire_at) {
        /* The field already has exactly this expiry: nothing
           changes, so no WATCH invalidation, but the command still
           answers 1, as in Redis. */
        return 1;
    }
    e->hash->field_expire[idx] = expire_at;
    entry_access(s, e);
    entry_touch(s, e);
    return 1;
}

long long store_hfield_ttl_ms(Store *s, const char *key, const char *field) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -2;
    if (e->type != ENTRY_HASH) return -1;
    long long idx = hash_find(e->hash, field);
    if (idx < 0) return -2;
    long long exp = e->hash->field_expire[idx];
    if (exp == -1) return -1;
    long long rem = exp - now_ms();
    return rem < 0 ? -2 : rem;
}

int store_hfield_persist(Store *s, const char *key, const char *field) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -2;
    if (e->type != ENTRY_HASH) return -1;
    long long idx = hash_find(e->hash, field);
    if (idx < 0) return -2;
    if (e->hash->field_expire[idx] == -1) return -1;
    e->hash->field_expire[idx] = -1;
    entry_access(s, e);
    entry_touch(s, e);
    return 1;
}

/* ---------- sorted sets ---------- */

long long store_zadd(Store *s, const char *key, const char *member,
                     double score) {
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_ZSET) return -1;
        int rc = zset_put(e->zset, member, score);
        if (rc < 0) return -2;
        if (rc != 2) {
            /* A new member or a changed score is a real change; an
               identical score re-add touches nothing, so a WATCH on
               the key is not invalidated by it. */
            entry_access(s, e);
            entry_touch(s, e);
        }
        return rc;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    e->zset = zset_new();
    if (!e->key || !e->zset) {
        entry_free(e);
        return -2;
    }
    e->type = ENTRY_ZSET;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    if (zset_put(e->zset, member, score) < 0) {
        entry_free(e);
        return -2;
    }
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return 1;
}

int store_zscore(Store *s, const char *key, const char *member,
                 double *out) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    zslNode *node = zset_find(e->zset, member);
    if (!node) return 0;
    *out = node->score;
    return 1;
}

long long store_zcard(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    return (long long)e->zset->len;
}

long long store_zrem(Store *s, const char *key, const char *member) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    if (!zset_remove(e->zset, member)) return 0;
    if (e->zset->len == 0) {
        /* A sorted set emptied by removing is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return 1;
}

/* Rank of a member: 1 = found (*out is the 0-based rank), 0 = key or
   member missing, -1 = wrong type. reverse ranks from the highest
   score down, as ZREVRANK would. */
int store_zrank(Store *s, const char *key, const char *member, int reverse,
                long long *out) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    zslNode *node = zset_find(e->zset, member);
    if (!node) return 0;
    /* zsl_get_rank is 1-based; a 0-based rank is one less, and the
       reversed rank counts down from the top. */
    long long rank = (long long)zsl_get_rank(e->zset->sl, node->score,
                                            member);
    *out = reverse ? (long long)e->zset->len - rank : rank - 1;
    return 1;
}

/* Members in [start, stop] (inclusive), in ascending score order, or
   descending when reverse is set. Negative indices count from the
   end, as in Redis, and out-of-range ends are clamped. Returns 0 on
   success (*n_out is 0 for a missing key or an empty range),
   -1 = wrong type, -2 = out of memory. *members_out is a malloc'd
   array of malloc'd strings and *scores_out a malloc'd array of the
   matching scores; the caller frees both. */
int store_zrange(Store *s, const char *key, long long start, long long stop,
                 int reverse, char ***members_out, double **scores_out,
                 size_t *n_out) {
    *members_out = NULL;
    *scores_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    ZSet *z = e->zset;
    long long len = (long long)z->len;
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop || start >= len) return 0;
    size_t n = (size_t)(stop - start + 1);
    char **members = malloc(n * sizeof(char *));
    double *scores = malloc(n * sizeof(double));
    if (!members || !scores) {
        free(members);
        free(scores);
        return -2;
    }
    for (size_t i = 0; i < n; i++) {
        /* Reversed ranges index into the reversed ordering, as in
           Redis: ZREVRANGE -2 -1 is the last two members of the
           highest-first sequence, not the ascending slice reversed.
           Ranks are 1-based, so the i-th element of the range is
           rank start+i+1 ascending, or len-start-i descending. */
        unsigned long rank = (unsigned long)(reverse
            ? len - start - (long long)i
            : start + (long long)i + 1);
        zslNode *node = zsl_get_by_rank(z->sl, rank);
        members[i] = strdup(node->member);
        if (!members[i]) {
            for (size_t j = 0; j < i; j++) free(members[j]);
            free(members);
            free(scores);
            return -2;
        }
        scores[i] = node->score;
    }
    *members_out = members;
    *scores_out = scores;
    *n_out = n;
    return 0;
}

/* Cursor-based iteration over a sorted set's members, in
   (score, member) order. The cursor is a 0-based rank into the
   skip list, so the scan starts at the node at rank cursor + 1
   and walks level 0 forward, collecting up to `count` members
   whose names match the glob. The next cursor is the rank after
   the last member returned, or 0 when the end was reached. */
int store_zscan(Store *s, const char *key, unsigned long long cursor,
                const char *pattern, size_t count,
                char ***members_out, double **scores_out,
                size_t *n_out, unsigned long long *next_out) {
    *members_out = NULL;
    *scores_out = NULL;
    *n_out = 0;
    *next_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    ZSet *z = e->zset;
    if (count == 0 || cursor >= z->len) return 0;
    char **members = NULL;
    double *scores = NULL;
    size_t n = 0, cap = 0;
    /* Ranks are 1-based, so the cursor's node is rank cursor + 1. */
    zslNode *node = zsl_get_by_rank(z->sl, (unsigned long)cursor + 1);
    size_t i = (size_t)cursor;
    while (node) {
        if (glob_match(pattern, node->member)) {
            if (n + 1 > cap) {
                size_t ncap = cap ? cap * 2 : 16;
                char **nm = realloc(members, ncap * sizeof(char *));
                if (!nm) {
                    for (size_t j = 0; j < n; j++) free(members[j]);
                    free(members);
                    free(scores);
                    return -2;
                }
                members = nm;
                double *ns = realloc(scores, ncap * sizeof(double));
                if (!ns) {
                    for (size_t j = 0; j < n; j++) free(members[j]);
                    free(members);
                    free(scores);
                    return -2;
                }
                scores = ns;
                cap = ncap;
            }
            members[n] = strdup(node->member);
            if (!members[n]) {
                for (size_t j = 0; j < n; j++) free(members[j]);
                free(members);
                free(scores);
                return -2;
            }
            scores[n] = node->score;
            n++;
            if (n >= count) {
                node = node->level[0].forward;
                i++;
                break;
            }
        }
        node = node->level[0].forward;
        i++;
    }
    *members_out = members;
    *scores_out = scores;
    *n_out = n;
    *next_out = (i >= z->len) ? 0 : (unsigned long long)i;
    return 0;
}

/* Members whose scores fall in [min, max], ascending by score, or
   descending when reverse is set, with an endpoint excluded when
   its flag is set. Skips `offset` matches and returns at most
   `count` (`count < 0` means all). The skip list finds the first
   match in O(log n) and level 0 walks the matching slice; a
   reversed scan walks it from the top down. */
int store_zrangebyscore(Store *s, const char *key, double min, int min_excl,
                        double max, int max_excl, long long offset,
                        long long count, int reverse,
                        char ***members_out, double **scores_out,
                        size_t *n_out) {
    *members_out = NULL;
    *scores_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    ZSet *z = e->zset;
    if (min > max) return 0;
    zslNode *first = zsl_first_in_range(z->sl, min, min_excl, max, max_excl);
    if (!first) return 0;
    /* Count the matches first so the result arrays are sized once. */
    size_t total = 0;
    for (zslNode *node = first; node; node = node->level[0].forward) {
        if (max_excl ? node->score >= max : node->score > max) break;
        total++;
    }
    if ((long long)total <= offset) return 0;
    size_t avail = total - (size_t)offset;
    size_t n = count < 0 || (long long)avail <= count ? avail : (size_t)count;
    char **members = malloc(n * sizeof(char *));
    double *scores = malloc(n * sizeof(double));
    if (!members || !scores) {
        free(members);
        free(scores);
        return -2;
    }
    size_t seen = 0, out = 0;
    zslNode *node;
    if (reverse) {
        /* Start at the last match and walk backwards, so the
           highest scores (and, on a tie, the last member) come
           first, as in Redis. */
        node = first;
        for (size_t i = 1; i < total; i++) node = node->level[0].forward;
        while (node && out < n) {
            /* Walking backwards the scores only fall, so stop
               once the lower bound is passed. */
            if (min_excl ? node->score <= min : node->score < min) break;
            if ((long long)seen++ < offset) {
                node = node->backward;
                continue;
            }
            members[out] = strdup(node->member);
            if (!members[out]) {
                for (size_t j = 0; j < out; j++) free(members[j]);
                free(members);
                free(scores);
                return -2;
            }
            scores[out] = node->score;
            out++;
            node = node->backward;
        }
    } else {
        node = first;
        while (node && out < n) {
            if (max_excl ? node->score >= max : node->score > max) break;
            if ((long long)seen++ < offset) {
                node = node->level[0].forward;
                continue;
            }
            members[out] = strdup(node->member);
            if (!members[out]) {
                for (size_t j = 0; j < out; j++) free(members[j]);
                free(members);
                free(scores);
                return -2;
            }
            scores[out] = node->score;
            out++;
            node = node->level[0].forward;
        }
    }
    *members_out = members;
    *scores_out = scores;
    *n_out = n;
    return 0;
}

/* Count the members whose scores fall in [min, max], with an
   endpoint excluded when its flag is set. The skip list finds the
   first match in O(log n) and the matching slice is walked once
   at level 0, so members outside the range are never visited and
   nothing is allocated. Equal bounds with either endpoint
   exclusive match nothing: zsl_first_in_range either skips past
   the bound or rejects the first node at it. */
long long store_zcount(Store *s, const char *key, double min, int min_excl,
                       double max, int max_excl) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    if (min > max) return 0;
    zslNode *node = zsl_first_in_range(e->zset->sl, min, min_excl,
                                       max, max_excl);
    long long n = 0;
    for (; node; node = node->level[0].forward) {
        if (max_excl ? node->score >= max : node->score > max) break;
        n++;
    }
    return n;
}

/* qsort comparator for member-name strings. */
static int cmp_str(const void *a, const void *b) {
    return strcmp(*(char *const *)a, *(char *const *)b);
}

/* Members whose names fall in [min, max] lexicographically, in
   member order, or reverse member order when reverse is set. A NULL
   min means -inf, a NULL max means +inf; an endpoint is excluded
   when its flag is set. Skips `offset` matches and returns at most
   `count` (`count < 0` means all). The skip list is ordered by
   (score, member), so a lex range cannot walk it in member order:
   the matches are collected with a level-0 scan and sorted by
   member, which is fine at the scale this store targets; a finite
   min above a finite max matches nothing, as with ZRANGEBYSCORE's
   reversed bounds. */
int store_zrangebylex(Store *s, const char *key, const char *min, int min_excl,
                      const char *max, int max_excl, long long offset,
                      long long count, int reverse,
                      char ***members_out, size_t *n_out) {
    *members_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    ZSet *z = e->zset;
    if (min && max && strcmp(min, max) > 0) return 0;
    char **members = NULL;
    size_t n = 0, cap = 0;
    for (zslNode *node = z->sl->header->level[0].forward; node;
         node = node->level[0].forward) {
        const char *m = node->member;
        if (min) {
            int c = strcmp(m, min);
            if (c < 0 || (c == 0 && min_excl)) continue;
        }
        if (max) {
            int c = strcmp(m, max);
            if (c > 0 || (c == 0 && max_excl)) continue;
        }
        if (n + 1 > cap) {
            size_t ncap = cap ? cap * 2 : 16;
            char **nm = realloc(members, ncap * sizeof(char *));
            if (!nm) {
                for (size_t j = 0; j < n; j++) free(members[j]);
                free(members);
                return -2;
            }
            members = nm;
            cap = ncap;
        }
        members[n] = strdup(m);
        if (!members[n]) {
            for (size_t j = 0; j < n; j++) free(members[j]);
            free(members);
            return -2;
        }
        n++;
    }
    if (n == 0) {
        free(members);
        return 0;
    }
    qsort(members, n, sizeof(char *), cmp_str);
    if (reverse) {
        /* Reverse the whole sorted slice first, so LIMIT applies
           to the reversed order, as in Redis. */
        for (size_t i = 0, j = n - 1; i < j; i++, j--) {
            char *tmp = members[i];
            members[i] = members[j];
            members[j] = tmp;
        }
    }
    if ((long long)n <= offset) {
        for (size_t j = 0; j < n; j++) free(members[j]);
        free(members);
        return 0;
    }
    size_t avail = n - (size_t)offset;
    size_t out_n = count < 0 || (long long)avail <= count ? avail
                                                          : (size_t)count;
    if (out_n == 0) {
        for (size_t j = 0; j < n; j++) free(members[j]);
        free(members);
        return 0;
    }
    /* Drop everything outside [offset, offset + out_n). */
    for (size_t j = 0; j < (size_t)offset; j++) free(members[j]);
    for (size_t j = (size_t)offset + out_n; j < n; j++) free(members[j]);
    memmove(members, members + offset, out_n * sizeof(char *));
    *members_out = members;
    *n_out = out_n;
    return 0;
}

/* Count the members whose names fall in [min, max]
   lexicographically, with the same bound conventions as
   store_zrangebylex. Like that function, the skip list is ordered
   by (score, member), so the count is a level-0 scan; unlike it,
   no members are collected or sorted, so the work is O(n) time
   and O(1) memory. */
long long store_zlexcount(Store *s, const char *key, const char *min,
                          int min_excl, const char *max, int max_excl) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    ZSet *z = e->zset;
    if (min && max && strcmp(min, max) > 0) return 0;
    long long n = 0;
    for (zslNode *node = z->sl->header->level[0].forward; node;
         node = node->level[0].forward) {
        const char *m = node->member;
        if (min) {
            int c = strcmp(m, min);
            if (c < 0 || (c == 0 && min_excl)) continue;
        }
        if (max) {
            int c = strcmp(m, max);
            if (c > 0 || (c == 0 && max_excl)) continue;
        }
        n++;
    }
    return n;
}

/* Remove the members whose scores fall in [min, max], with an
   endpoint excluded when its flag is set. The skip list finds the
   first match in O(log n); the matching slice is walked once at
   level 0, each member dropped through zset_remove, which keeps
   the dict and the skip list in step. The next node is saved before
   the removal, since removing frees the node being stood on. */
long long store_zremrangebyscore(Store *s, const char *key, double min,
                                 int min_excl, double max, int max_excl) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    if (min > max) return 0;
    ZSet *z = e->zset;
    zslNode *node = zsl_first_in_range(z->sl, min, min_excl, max, max_excl);
    if (!node) return 0;
    long long removed = 0;
    while (node) {
        if (max_excl ? node->score >= max : node->score > max) break;
        zslNode *next = node->level[0].forward;
        if (zset_remove(z, node->member)) removed++;
        node = next;
    }
    if (removed == 0) return 0;
    if (z->len == 0) {
        /* A sorted set emptied by removing is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return removed;
}

/* Remove the members ranked [start, stop] (inclusive, 0-based),
   with negative indices counting from the end, as in ZRANGE, and
   out-of-range ends clamped. The node at rank start + 1 is found in
   O(log n); the slice is walked once at level 0, each member
   dropped through zset_remove, which keeps the dict and the skip
   list in step. The next node is saved before the removal, since
   removing frees the node being stood on. */
long long store_zremrangebyrank(Store *s, const char *key, long long start,
                                long long stop) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    ZSet *z = e->zset;
    long long len = (long long)z->len;
    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;
    if (start > stop || start >= len) return 0;
    zslNode *node = zsl_get_by_rank(z->sl, (unsigned long)start + 1);
    long long removed = 0;
    while (node && removed <= stop - start) {
        zslNode *next = node->level[0].forward;
        if (zset_remove(z, node->member)) removed++;
        node = next;
    }
    if (removed == 0) return 0;
    if (z->len == 0) {
        /* A sorted set emptied by removing is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return removed;
}

/* Remove the members whose names fall in [min, max]
   lexicographically, with the same bound conventions as
   store_zrangebylex. The skip list is ordered by (score, member),
   so a lex range cannot walk it in order: the matching slice is
   found with a level-0 scan and each member is dropped through
   zset_remove, which keeps the dict and the skip list in step. The
   next node is saved before the removal, since removing frees the
   node being stood on. */
long long store_zremrangebylex(Store *s, const char *key, const char *min,
                              int min_excl, const char *max, int max_excl) {
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    if (min && max && strcmp(min, max) > 0) return 0;
    ZSet *z = e->zset;
    long long removed = 0;
    for (zslNode *node = z->sl->header->level[0].forward; node;) {
        const char *m = node->member;
        zslNode *next = node->level[0].forward;
        if (min) {
            int c = strcmp(m, min);
            if (c < 0 || (c == 0 && min_excl)) {
                node = next;
                continue;
            }
        }
        if (max) {
            int c = strcmp(m, max);
            if (c > 0 || (c == 0 && max_excl)) {
                node = next;
                continue;
            }
        }
        if (zset_remove(z, m)) removed++;
        node = next;
    }
    if (removed == 0) return 0;
    if (z->len == 0) {
        /* A sorted set emptied by removing is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    return removed;
}

/* Add increment to a member's score, creating the member (with score
   = increment) and the key when missing. Returns 1 when the member
   is new, 0 when an existing member's score changed, 2 when nothing
   changed (increment 0 on a member already there), -1 = wrong type,
   -2 = out of memory. *out is the member's new score. */
int store_zincrby(Store *s, const char *key, const char *member,
                  double incr, double *out) {
    Entry *e = store_find(s, key, NULL);
    if (e) {
        if (e->type != ENTRY_ZSET) return -1;
        zslNode *node = zset_find(e->zset, member);
        if (node) {
            double cur = node->score;
            if (incr == 0) {
                *out = cur;
                return 2;
            }
            double next = cur + incr;
            int rc = zset_put(e->zset, member, next);
            if (rc < 0) return -2;
            entry_access(s, e);
            entry_touch(s, e);
            *out = next;
            return 0;
        }
        int rc = zset_put(e->zset, member, incr);
        if (rc < 0) return -2;
        entry_access(s, e);
        entry_touch(s, e);
        *out = incr;
        return 1;
    }
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    e->zset = zset_new();
    if (!e->key || !e->zset) {
        entry_free(e);
        return -2;
    }
    e->type = ENTRY_ZSET;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    if (zset_put(e->zset, member, incr) < 0) {
        entry_free(e);
        return -2;
    }
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    *out = incr;
    return 1;
}

/* Pop `count` members from the lowest-score end (from_max = 0) or the
   highest-score end (from_max = 1). The popped members come back in
   score order — the lowest (or highest) first, as in Redis — and the
   key is deleted when the last member is popped, as with ZREM. */
int store_zpop(Store *s, const char *key, long long count, int from_max,
               char ***members_out, double **scores_out, size_t *n_out) {
    *members_out = NULL;
    *scores_out = NULL;
    *n_out = 0;
    Entry **pp = NULL;
    Entry *e = store_find(s, key, &pp);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    ZSet *z = e->zset;
    size_t n = (size_t)count < z->len ? (size_t)count : z->len;
    if (n == 0) return 0;
    char **members = malloc(n * sizeof(char *));
    double *scores = malloc(n * sizeof(double));
    if (!members || !scores) {
        free(members);
        free(scores);
        return -2;
    }
    /* Collect the members to pop first, so an OOM while copying
       leaves the set untouched. Popping from the top returns the
       highest score first, as in Redis; popping from the bottom
       returns the lowest first. The cursor walks from the end
       without removing anything yet. */
    zslNode *cursor = from_max ? z->sl->tail
                               : z->sl->header->level[0].forward;
    for (size_t i = 0; i < n; i++) {
        members[i] = strdup(cursor->member);
        if (!members[i]) {
            for (size_t j = 0; j < i; j++) free(members[j]);
            free(members);
            free(scores);
            return -2;
        }
        scores[i] = cursor->score;
        cursor = from_max ? cursor->backward : cursor->level[0].forward;
    }
    /* The copies are safe in members[] now; remove the originals. */
    for (size_t i = 0; i < n; i++) {
        zdict_remove(z->dict, members[i]);
        zslNode *gone = zsl_delete(z->sl, scores[i], members[i]);
        if (gone) {
            free(gone->member);
            free(gone);
        }
        z->len--;
    }
    if (z->len == 0) {
        /* A sorted set emptied by popping is gone, as in Redis. */
        *pp = e->next;
        store_drop_entry(s, e);
        s->count--;
    } else {
        entry_access(s, e);
        entry_touch(s, e);
    }
    *members_out = members;
    *scores_out = scores;
    *n_out = n;
    return 0;
}

/* `count` random members: count > 0 returns distinct members (at most
   the whole set), count < 0 returns -count members sampled with
   replacement, count == 0 returns none. Distinct sampling is a
   partial Fisher-Yates shuffle over an array of 1-based ranks, so
   no member comes back twice and no retry loop is needed. */
int store_zrandmember(Store *s, const char *key, long long count,
                      char ***members_out, double **scores_out,
                      size_t *n_out) {
    *members_out = NULL;
    *scores_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    ZSet *z = e->zset;
    if (count == 0 || z->len == 0) return 0;
    size_t n;
    int with_replacement = count < 0;
    if (with_replacement) {
        /* -count, computed in unsigned arithmetic so LLONG_MIN does
           not overflow; a huge count just fails the allocation
           below and answers out of memory. */
        unsigned long long want = (unsigned long long)(-(count + 1)) + 1;
        n = want > (unsigned long long)SIZE_MAX ? SIZE_MAX : (size_t)want;
    } else {
        n = (size_t)count < z->len ? (size_t)count : z->len;
    }
    char **members = malloc(n * sizeof(char *));
    double *scores = malloc(n * sizeof(double));
    if (!members || !scores) {
        free(members);
        free(scores);
        return -2;
    }
    if (with_replacement) {
        for (size_t i = 0; i < n; i++) {
            /* Ranks are 1-based; a random rank is O(log n) in the
               skip list. */
            unsigned long rank = (unsigned long)((size_t)rand() % z->len) + 1;
            zslNode *node = zsl_get_by_rank(z->sl, rank);
            members[i] = strdup(node->member);
            if (!members[i]) {
                for (size_t j = 0; j < i; j++) free(members[j]);
                free(members);
                free(scores);
                return -2;
            }
            scores[i] = node->score;
        }
    } else {
        size_t *idx = malloc(z->len * sizeof(size_t));
        if (!idx) {
            free(members);
            free(scores);
            return -2;
        }
        for (size_t i = 0; i < z->len; i++) idx[i] = i + 1; /* ranks */
        for (size_t i = 0; i < n; i++) {
            size_t j = i + (size_t)rand() % (z->len - i);
            size_t tmp = idx[i];
            idx[i] = idx[j];
            idx[j] = tmp;
            zslNode *node = zsl_get_by_rank(z->sl, idx[i]);
            members[i] = strdup(node->member);
            if (!members[i]) {
                for (size_t k = 0; k < i; k++) free(members[k]);
                free(members);
                free(scores);
                free(idx);
                return -2;
            }
            scores[i] = node->score;
        }
        free(idx);
    }
    *members_out = members;
    *scores_out = scores;
    *n_out = n;
    return 0;
}

/* ---------- HyperLogLog ---------- */

/* MurmurHash64A (MurmurHash2, 64-bit): a uniform 64-bit hash of the
   element, so the register index and the leading-zero count the
   HyperLogLog derives from it are unbiased. Fixed seed 0, so a
   PFADD replayed from the AOF or a replication stream rebuilds
   exactly the same registers. The 8-byte chunks are copied with
   memcpy, never read unaligned. */
static uint64_t hll_hash64(const char *data, size_t len) {
    const uint64_t m = 0xc6a4a7935bd1e995ULL;
    const int r = 47;
    uint64_t h = 0x8445d61a4e774912ULL ^ (len * m);
    size_t nblocks = len / 8;
    for (size_t i = 0; i < nblocks; i++) {
        uint64_t k;
        memcpy(&k, data + i * 8, 8);
        k *= m;
        k ^= k >> r;
        k *= m;
        h ^= k;
        h *= m;
    }
    const unsigned char *tail = (const unsigned char *)data + nblocks * 8;
    switch (len & 7) {
    case 7: h ^= (uint64_t)tail[6] << 48; /* fall through */
    case 6: h ^= (uint64_t)tail[5] << 40; /* fall through */
    case 5: h ^= (uint64_t)tail[4] << 32; /* fall through */
    case 4: h ^= (uint64_t)tail[3] << 24; /* fall through */
    case 3: h ^= (uint64_t)tail[2] << 16; /* fall through */
    case 2: h ^= (uint64_t)tail[1] << 8;  /* fall through */
    case 1: h ^= (uint64_t)tail[0];
        h *= m;
    default: break;
    }
    h ^= h >> r;
    h *= m;
    h ^= h >> r;
    return h;
}

/* The position of the first 1-bit in the hash after the register
   index, 1-based: the top HLL_P bits are the index, the remaining
   64 - HLL_P bits carry the run of leading zeros. At most
   64 - HLL_P + 1 (51) when the rest is all zeros. */
static int hll_rho(uint64_t h) {
    uint64_t w = h << HLL_P;
    if (w == 0) return 64 - HLL_P + 1;
    return __builtin_clzll(w) + 1;
}

/* The standard HyperLogLog estimate for one register set: the
   harmonic-mean estimator, linear counting when the raw estimate
   is small and registers are still empty, and the large-range
   correction above 2^32 / 30 (unreachable with a 64-bit hash at
   this scale, kept for the formula's sake). Rounded to the
   nearest integer: the linear-counting value for a handful of
   elements lands just under the integer (2.9999 for three
   distinct elements), and truncating would report one less. */
static long long hll_estimate(const unsigned char *regs) {
    double sum = 0;
    long long zeros = 0;
    for (size_t i = 0; i < HLL_REGISTERS; i++) {
        sum += 1.0 / (double)(1ULL << regs[i]);
        if (regs[i] == 0) zeros++;
    }
    double alpha = 0.7213 / (1.0 + 1.079 / (double)HLL_REGISTERS);
    double est = alpha * (double)HLL_REGISTERS * (double)HLL_REGISTERS / sum;
    if (est <= 2.5 * (double)HLL_REGISTERS && zeros > 0)
        est = (double)HLL_REGISTERS * log((double)HLL_REGISTERS / (double)zeros);
    else if (est > 143165576.5) /* 2^32 / 30 */
        est = -4294967296.0 * log(1.0 - est / 4294967296.0);
    return (long long)(est + 0.5);
}

/* The registers of a stored HyperLogLog value, or NULL when the
   entry is not a valid one: the caller has already checked the
   entry exists and holds a string. */
static unsigned char *hll_regs(Entry *e) {
    if (e->value_len != HLL_LEN || memcmp(e->value, HLL_MAGIC, 4) != 0)
        return NULL;
    return (unsigned char *)e->value + 4;
}

int store_pfadd(Store *s, const char *key, const char **elems, int nelems,
                int *changed_out) {
    Entry *e = store_find(s, key, NULL);
    unsigned char *regs = NULL;
    char *buf = NULL;
    if (e) {
        if (e->type != ENTRY_STRING) return -1;
        regs = hll_regs(e);
        if (!regs) return -3;
    } else {
        buf = calloc(1, HLL_LEN);
        if (!buf) return -2;
        memcpy(buf, HLL_MAGIC, 4);
        regs = (unsigned char *)buf + 4;
    }
    int changed = 0;
    for (int i = 0; i < nelems; i++) {
        uint64_t h = hll_hash64(elems[i], strlen(elems[i]));
        size_t idx = (size_t)(h >> (64 - HLL_P));
        int rho = hll_rho(h);
        if (rho > regs[idx]) {
            regs[idx] = (unsigned char)rho;
            changed = 1;
        }
    }
    if (buf) {
        /* A new key: any element changes a register (rho >= 1 over
           zeroed registers), so changed is 1 here. */
        if (!store_set_len(s, key, buf, HLL_LEN, -1)) {
            free(buf);
            return -2;
        }
        free(buf);
    } else if (changed) {
        entry_access(s, e);
        entry_touch(s, e);
    }
    *changed_out = changed;
    return 0;
}

int store_pfcount(Store *s, const char **keys, int nkeys, long long *out) {
    unsigned char *merged = calloc(HLL_REGISTERS, 1);
    if (!merged) return -2;
    for (int k = 0; k < nkeys; k++) {
        Entry *e = store_find(s, keys[k], NULL);
        if (!e) continue; /* missing counts as empty */
        if (e->type != ENTRY_STRING) {
            free(merged);
            return -1;
        }
        unsigned char *regs = hll_regs(e);
        if (!regs) {
            free(merged);
            return -3;
        }
        entry_access(s, e);
        for (size_t i = 0; i < HLL_REGISTERS; i++)
            if (regs[i] > merged[i]) merged[i] = regs[i];
    }
    *out = hll_estimate(merged);
    free(merged);
    return 0;
}

int store_pfmerge(Store *s, const char *dest, const char **sources,
                  int nsources, int *changed_out) {
    /* The destination's own registers, when it already holds a
       HyperLogLog: the merge is compared against them afterwards,
       so reproducing dest exactly is a no-op. A plain string or a
       non-string at dest is an error, never a silent overwrite. */
    Entry *de = store_find(s, dest, NULL);
    unsigned char *dregs = NULL;
    if (de) {
        if (de->type != ENTRY_STRING) return -1;
        dregs = hll_regs(de);
        if (!dregs) return -3;
    }
    unsigned char *merged = calloc(HLL_REGISTERS, 1);
    if (!merged) return -2;
    for (int k = 0; k < nsources; k++) {
        Entry *e = store_find(s, sources[k], NULL);
        if (!e) continue; /* missing counts as empty */
        if (e->type != ENTRY_STRING) {
            free(merged);
            return -1;
        }
        unsigned char *regs = hll_regs(e);
        if (!regs) {
            free(merged);
            return -3;
        }
        entry_access(s, e);
        for (size_t i = 0; i < HLL_REGISTERS; i++)
            if (regs[i] > merged[i]) merged[i] = regs[i];
    }
    if (dregs && memcmp(merged, dregs, HLL_REGISTERS) == 0) {
        /* The merge reproduces dest exactly: change nothing, so
           the version (and WATCH) and the AOF are untouched. */
        free(merged);
        *changed_out = 0;
        return 0;
    }
    char *buf = malloc(HLL_LEN);
    if (!buf) {
        free(merged);
        return -2;
    }
    memcpy(buf, HLL_MAGIC, 4);
    memcpy(buf + 4, merged, HLL_REGISTERS);
    free(merged);
    /* store_set_len with expire_at -1 clears the TTL, as in Redis,
       and stamps the new version; it also replaces any string
       value wholesale, which is exactly the overwrite PFMERGE
       needs (the type checks above already rejected the rest). */
    if (!store_set_len(s, dest, buf, HLL_LEN, -1)) {
        free(buf);
        return -2;
    }
    free(buf);
    *changed_out = 1;
    return 0;
}

/* ---------- GEO (GEOADD / GEODIST) ----------
 * The 52-bit geohash Redis stores as a sorted-set score: 26
 * latitude bits and 26 longitude bits interleaved, latitude in
 * the even bit positions, longitude in the odd ones — the same
 * bit-spreading trick Redis's geohash.c uses. */

#define GEO_STEP 26 /* 26 bits per axis, 52 bits total */
#define GEO_EARTH_RADIUS 6372797.560856 /* metres, as in Redis */

/* Spread the low 32 bits of xlo to the even bit positions and of
   ylo to the odd ones. */
static uint64_t geo_interleave64(uint32_t xlo, uint32_t ylo) {
    static const uint64_t B[] = {0x5555555555555555ULL, 0x3333333333333333ULL,
                                 0x0F0F0F0F0F0F0F0FULL, 0x00FF00FF00FF00FFULL,
                                 0x0000FFFF0000FFFFULL};
    uint64_t x = xlo;
    uint64_t y = ylo;
    x = (x | (x << 16)) & B[4];
    y = (y | (y << 16)) & B[4];
    x = (x | (x << 8)) & B[3];
    y = (y | (y << 8)) & B[3];
    x = (x | (x << 4)) & B[2];
    y = (y | (y << 4)) & B[2];
    x = (x | (x << 2)) & B[1];
    y = (y | (y << 2)) & B[1];
    x = (x | (x << 1)) & B[0];
    y = (y | (y << 1)) & B[0];
    return x | (y << 1);
}

/* Undo geo_interleave64: the low 32 bits of the result are the
   even-position bits, the high 32 the odd-position ones. */
static uint64_t geo_deinterleave64(uint64_t interleaved) {
    static const uint64_t B[] = {0x5555555555555555ULL, 0x3333333333333333ULL,
                                 0x0F0F0F0F0F0F0F0FULL, 0x00FF00FF00FF00FFULL,
                                 0x0000FFFF0000FFFFULL, 0x00000000FFFFFFFFULL};
    uint64_t x = interleaved;
    uint64_t y = interleaved >> 1;
    x = (x | (x >> 0)) & B[0];
    y = (y | (y >> 0)) & B[0];
    x = (x | (x >> 1)) & B[1];
    y = (y | (y >> 1)) & B[1];
    x = (x | (x >> 2)) & B[2];
    y = (y | (y >> 2)) & B[2];
    x = (x | (x >> 4)) & B[3];
    y = (y | (y >> 4)) & B[3];
    x = (x | (x >> 8)) & B[4];
    y = (y | (y >> 8)) & B[4];
    x = (x | (x >> 16)) & B[5];
    y = (y | (y >> 16)) & B[5];
    return x | (y << 32);
}

/* The 52-bit geohash of a coordinate pair over a given latitude
   range: each axis is scaled to a 26-bit fixed-point value over its
   range (truncated, as in Redis), then interleaved with latitude in
   the even positions. */
static uint64_t geo_encode_range(double lon, double lat,
                                 double lat_min, double lat_max) {
    double lat_offset = (lat - lat_min) / (lat_max - lat_min);
    double lon_offset = (lon - GEO_LON_MIN) / (GEO_LON_MAX - GEO_LON_MIN);
    uint32_t ilat = (uint32_t)(lat_offset * (double)(1ULL << GEO_STEP));
    uint32_t ilon = (uint32_t)(lon_offset * (double)(1ULL << GEO_STEP));
    return geo_interleave64(ilat, ilon);
}

static uint64_t geo_encode(double lon, double lat) {
    return geo_encode_range(lon, lat, GEO_LAT_MIN, GEO_LAT_MAX);
}

/* The centre of the geohash cell a hash names, as in Redis's
   geohashDecode: the decoded coordinate is the cell centre, not
   the coordinate that was encoded. */
static void geo_decode(uint64_t hash, double *lon_out, double *lat_out) {
    uint64_t sep = geo_deinterleave64(hash);
    uint32_t ilat = (uint32_t)(sep & 0xFFFFFFFFULL);
    uint32_t ilon = (uint32_t)(sep >> 32);
    *lat_out = GEO_LAT_MIN + ((double)ilat + 0.5) *
               (GEO_LAT_MAX - GEO_LAT_MIN) / (double)(1ULL << GEO_STEP);
    *lon_out = GEO_LON_MIN + ((double)ilon + 0.5) *
               (GEO_LON_MAX - GEO_LON_MIN) / (double)(1ULL << GEO_STEP);
}

/* A sorted-set score as a geohash: scores GEOADD writes are
   52-bit integers, exactly representable, but a plain sorted set
   can hold any double, and a double outside [0, 2^52) has no
   defined conversion to uint64_t, so clamp before the cast. */
static uint64_t geo_score_to_hash(double score) {
    if (!(score >= 0.0)) return 0;
    if (score >= 4503599627370496.0) return 4503599627370495ULL;
    return (uint64_t)score;
}

/* Decode a sorted-set score as a geohash, as in Redis's
   decodeGeohash: NaN, a negative score, a score of 2^64 or more,
   and a score of exactly 0 (an all-zero hash) all fail to decode,
   so a member holding such a score has no position. Returns 1 on
   success, 0 when the score does not decode. */
static int geo_decode_score(double score, double *lon_out, double *lat_out) {
    if (!(score >= 0.0) || score >= 18446744073709551616.0 || score == 0.0)
        return 0;
    geo_decode((uint64_t)score, lon_out, lat_out);
    return 1;
}

/* Haversine distance in metres, as in Redis's geohashGetDistance.
   The sqrt argument is clamped to 1: antipodal points can round
   a hair past it, and asin of that is NaN. */
static double geo_distance_m(double lon1, double lat1,
                             double lon2, double lat2) {
    double lat1r = lat1 * M_PI / 180.0;
    double lon1r = lon1 * M_PI / 180.0;
    double lat2r = lat2 * M_PI / 180.0;
    double lon2r = lon2 * M_PI / 180.0;
    double u = sin((lat2r - lat1r) / 2.0);
    double v = sin((lon2r - lon1r) / 2.0);
    double a = u * u + cos(lat1r) * cos(lat2r) * v * v;
    if (a > 1.0) a = 1.0;
    return 2.0 * GEO_EARTH_RADIUS * asin(sqrt(a));
}

long long store_geoadd(Store *s, const char *key, double lon, double lat,
                       const char *member) {
    /* The score is the 52-bit geohash, exactly representable as a
       double, so store_zadd carries it like any other score — and
       a re-add at the same coordinates is the same-score no-op,
       which neither logs nor invalidates a WATCH, and the TTL
       survives, as with ZADD. */
    double score = (double)geo_encode(lon, lat);
    return store_zadd(s, key, member, score);
}

int store_geodist(Store *s, const char *key, const char *m1, const char *m2,
                  double *out) {
    double s1, s2;
    int r1 = store_zscore(s, key, m1, &s1);
    if (r1 == -1) return -1;
    if (r1 == 0) return 0;
    int r2 = store_zscore(s, key, m2, &s2);
    if (r2 == -1) return -1;
    if (r2 == 0) return 0;
    double lon1, lat1, lon2, lat2;
    geo_decode(geo_score_to_hash(s1), &lon1, &lat1);
    geo_decode(geo_score_to_hash(s2), &lon2, &lat2);
    *out = geo_distance_m(lon1, lat1, lon2, lat2);
    return 1;
}

int store_geopos(Store *s, const char *key, const char *member,
                 double *lon_out, double *lat_out) {
    double score;
    int rc = store_zscore(s, key, member, &score);
    if (rc == -1) return -1;
    if (rc == 0) return 0;
    if (!geo_decode_score(score, lon_out, lat_out)) return 0;
    return 1;
}

/* The 11-character base32 geohash string of a 52-bit hash, as in
   Redis's GEOHASH: the first ten characters take five bits each
   from the top of the hash, and the eleventh is always '0' — 52
   bits cannot fill 55, so Redis assumes zero for the last five. */
static void geo_hash_string(uint64_t hash, char out[12]) {
    static const char *alphabet = "0123456789bcdefghjkmnpqrstuvwxyz";
    for (int i = 0; i < 10; i++)
        out[i] = alphabet[(hash >> (52 - (i + 1) * 5)) & 0x1f];
    out[10] = '0';
    out[11] = '\0';
}

int store_geohash(Store *s, const char *key, const char *member,
                  char out[12]) {
    /* The stored hash uses latitude [-85.05112878, 85.05112878],
       while the standard geohash string uses [-90, 90], so the
       score is decoded back to the centre of its geohash cell and
       re-encoded over the standard ranges first, as in Redis. */
    double lon, lat;
    int rc = store_geopos(s, key, member, &lon, &lat);
    if (rc != 1) return rc;
    geo_hash_string(geo_encode_range(lon, lat, -90.0, 90.0), out);
    return 1;
}

/* ---------- GEOSEARCH / GEORADIUS ----------
 * The search prunes by geohash cell, as in Redis: the skip list
 * serves the score ranges of the cells covering the shape (see
 * geo_cell_ranges), so only members in those cells are decoded and
 * tested against the shape. The scan pre-filters on the shape's
 * latitude/longitude bounding box (computed once per search), so a
 * member inside a scanned cell but outside the box skips the
 * haversine: a circle's box is a superset of the circle, and a
 * box search's box is the test itself, so the results are the
 * same as the unfiltered scan. On a 200k-member worldwide set a
 * 100 km radius search costs 0.04 ms instead of ~90 ms, a 200x200 km
 * box 0.05 ms, and a 1000 km radius search 2.7-4.1 ms (mostly
 * collecting and replying its 843 hits) — medians of repeated runs
 * on the same host; a shape too large for any cell cover still
 * falls back to the full scan. */

struct geo_collect_arg {
    double clon, clat;
    int is_box;
    double radius_m, width_m, height_m;
    /* Half-extents of the shape's bounding box, in degrees,
       computed once per search by store_geosearch. */
    double lat_half, lon_half;
    GeoSearchHit *hits;
    size_t n, cap;
    int oom;
};

/* qsort comparators for the collected hits: by distance from the
   centre, ties broken by member name so the order is deterministic
   (Redis leaves ties unspecified). */
static int cmp_geo_hit_asc(const void *a, const void *b) {
    const GeoSearchHit *x = a, *y = b;
    if (x->dist_m < y->dist_m) return -1;
    if (x->dist_m > y->dist_m) return 1;
    return strcmp(x->member, y->member);
}

static int cmp_geo_hit_desc(const void *a, const void *b) {
    const GeoSearchHit *x = a, *y = b;
    if (x->dist_m > y->dist_m) return -1;
    if (x->dist_m < y->dist_m) return 1;
    return strcmp(x->member, y->member);
}

static int geo_collect_cb(const char *member, double score, void *arg) {
    struct geo_collect_arg *a = arg;
    double lon, lat;
    /* A score that does not decode as a geohash has no position,
       so the member can never be inside the shape. */
    if (!geo_decode_score(score, &lon, &lat)) return 0;
    /* Bounding-box pre-filter, before the haversine: a point
       outside the shape's box cannot be inside the shape.
       Longitude wraps, so the difference is normalised to
       [-180, 180]. For a box search this is the inside test
       itself, so a member that passes is in; for a circle the
       box is a superset of the circle, so a member that passes
       still needs the haversine below. */
    double dlat = fabs(lat - a->clat);
    double dlon = fabs(lon - a->clon);
    if (dlon > 180.0) dlon = 360.0 - dlon;
    if (dlat > a->lat_half || dlon > a->lon_half) return 0;
    double dist = geo_distance_m(a->clon, a->clat, lon, lat);
    /* The box is width_m east-west by height_m north-south,
       centred on (clon, clat): a point is inside when its
       latitude is within height/2 of the centre and its
       longitude within width/2, each converted to degrees at
       the centre's latitude (a degree of longitude is
       cos(latitude) of a degree of latitude). */
    int inside = a->is_box ? 1 : dist <= a->radius_m;
    if (!inside) return 0;
    if (a->n == a->cap) {
        size_t ncap = a->cap ? a->cap * 2 : 16;
        GeoSearchHit *grown = realloc(a->hits, ncap * sizeof(*grown));
        if (!grown) {
            a->oom = 1;
            return 1;
        }
        a->hits = grown;
        a->cap = ncap;
    }
    char *copy = strdup(member);
    if (!copy) {
        a->oom = 1;
        return 1;
    }
    a->hits[a->n].member = copy;
    a->hits[a->n].dist_m = dist;
    a->hits[a->n].lon = lon;
    a->hits[a->n].lat = lat;
    /* The hash is the stored score as an integer, as in Redis's
       WITHHASH; the score decoded fine, so it is below 2^64 and
       the cast is defined. */
    a->hits[a->n].hash = (uint64_t)score;
    a->n++;
    return 0;
}

/* Visit the members whose scores fall in [min, max], in (score,
   member) order: the skip list finds the first node in range in
   O(log n) and level 0 walks the slice. The caller must have
   checked min <= max. */
static int zset_foreach_score_range(const ZSet *z, double min, double max,
                                    zset_foreach_fn fn, void *arg) {
    if (!z || !z->sl) return -1;
    zslNode *node = zsl_first_in_range(z->sl, min, 0, max, 0);
    for (; node; node = node->level[0].forward) {
        if (node->score > max) break;
        int rc = fn(node->member, node->score, arg);
        if (rc) return rc;
    }
    return 0;
}

/* qsort comparator for score ranges: by low end, ties by high end. */
static int cmp_geo_range(const void *a, const void *b) {
    const double *x = a, *y = b;
    if (x[0] < y[0]) return -1;
    if (x[0] > y[0]) return 1;
    if (x[1] < y[1]) return -1;
    if (x[1] > y[1]) return 1;
    return 0;
}

/* The score ranges of the geohash cells covering a search shape, as
   in Redis's geohashGetAreasByShape. A geohash cell at step k (k
   bits per axis) is one contiguous score range: its top 2k hash
   bits are the interleaved top k bits of each axis, so the range is
   [prefix << (52-2k), ((prefix+1) << (52-2k)) - 1]. The centre
   cell holds the centre point, and a cell at least as wide as the
   shape's half-extent in each axis can only sit one cell away from
   it in either axis — a point of the shape is at most one
   half-extent from the centre, and the centre is somewhere inside
   its cell — so the 3x3 neighbourhood of the centre cell covers
   the whole shape. Latitude neighbours past a pole do not exist
   and are skipped; longitude wraps at the antimeridian. The step
   is the finest one whose cells are still that wide, so the ranges
   are as small as the cover allows; when even the coarsest cells
   (step 1) are too narrow — a shape spanning most of the earth —
   there is no cover and the caller falls back to a full scan.
   Ranges are sorted by their low end and merged where they overlap
   or touch, so a member is visited at most once and, scanned low
   to high, in (score, member) order. Writes at most 10 ranges into
   `ranges` and returns how many, or -1 when no cover exists. */
static int geo_cell_ranges(double clon, double clat, double lat_half,
                           double lon_half, double (*ranges)[2]) {
    int step;
    for (step = 26; step >= 1; step--) {
        double lat_ext = (GEO_LAT_MAX - GEO_LAT_MIN) / (double)(1ULL << step);
        double lon_ext = 360.0 / (double)(1ULL << step);
        if (lat_ext >= lat_half && lon_ext >= lon_half) break;
    }
    if (step < 1) return -1;
    uint64_t n_cells = 1ULL << step;
    double lat_ext = (GEO_LAT_MAX - GEO_LAT_MIN) / (double)n_cells;
    double lon_ext = 360.0 / (double)n_cells;
    long long ilat = (long long)((clat - GEO_LAT_MIN) / lat_ext);
    long long ilon = (long long)((clon - GEO_LON_MIN) / lon_ext);
    if (ilat < 0) ilat = 0;
    if (ilat > (long long)n_cells - 1) ilat = (long long)n_cells - 1;
    if (ilon < 0) ilon = 0;
    if (ilon > (long long)n_cells - 1) ilon = (long long)n_cells - 1;
    int shift = 52 - 2 * step;
    int nranges = 0;
    for (int dlat = -1; dlat <= 1; dlat++) {
        long long nlat = ilat + dlat;
        if (nlat < 0 || nlat >= (long long)n_cells) continue;
        for (int dlon = -1; dlon <= 1; dlon++) {
            long long nlon = ilon + dlon;
            nlon %= (long long)n_cells;
            if (nlon < 0) nlon += (long long)n_cells;
            uint64_t prefix = geo_interleave64((uint32_t)nlat,
                                               (uint32_t)nlon);
            /* The bounds are integers below 2^52, so the casts
               to double are exact. */
            ranges[nranges][0] = (double)(prefix << shift);
            ranges[nranges][1] = (double)(((prefix + 1) << shift) - 1);
            nranges++;
        }
    }
    /* Members at exactly longitude 180 or latitude 85.05112878
       encode to scores at or above 2^52 — outside every cell
       range, since a cell range tops out at 2^52 - 1 — so when the
       shape reaches the top latitude or the antimeridian, scan the
       overflow scores too: every score with bit 52 or 53 set lives
       in [2^52, 2^52 + 2^53]. The callback still tests each
       member's decoded position, so the extra range can only add
       members the shape truly contains. (Only the top edges
       overflow: longitude -180 and latitude -85.05112878 encode to
       zero on their axis, inside the ordinary ranges.) */
    if (clat + lat_half >= GEO_LAT_MAX ||
        clon + lon_half >= 180.0 || clon - lon_half <= -180.0) {
        ranges[nranges][0] = 4503599627370496.0;   /* 2^52 */
        ranges[nranges][1] = 13510798882111488.0; /* 2^52 + 2^53 */
        nranges++;
    }
    qsort(ranges, (size_t)nranges, sizeof(*ranges), cmp_geo_range);
    int merged = 0;
    for (int i = 0; i < nranges; i++) {
        if (merged > 0 && ranges[i][0] <= ranges[merged - 1][1] + 1.0) {
            if (ranges[i][1] > ranges[merged - 1][1])
                ranges[merged - 1][1] = ranges[i][1];
        } else {
            ranges[merged][0] = ranges[i][0];
            ranges[merged][1] = ranges[i][1];
            merged++;
        }
    }
    return merged;
}

int store_geosearch(Store *s, const char *key, double clon, double clat,
                    int is_box, double radius_m, double width_m,
                    double height_m, int sort_desc, long long count,
                    int count_any, GeoSearchHit **hits_out, size_t *n_out) {
    *hits_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_ZSET) return -1;
    entry_access(s, e);
    struct geo_collect_arg arg;
    memset(&arg, 0, sizeof(arg));
    arg.clon = clon;
    arg.clat = clat;
    arg.is_box = is_box;
    arg.radius_m = radius_m;
    arg.width_m = width_m;
    arg.height_m = height_m;
    /* The shape's bounding box in degrees, once per search. A
       degree of latitude is m_per_deg metres; a degree of
       longitude is that times cos(latitude). For a box the
       half-extents are height/2 and width/2 converted at the
       centre's latitude, exactly the inside test. For a circle
       the latitude half-extent is the radius in degrees, and
       the longitude half-extent is bounded at the latitude
       nearest the pole the circle reaches — a degree of
       longitude is shortest there, so a point inside the
       circle can never sit further east or west than that.
       Either half-extent is clamped to 180 (a circle that
       reaches a pole, or a radius past half the earth, spans
       every longitude), and a centre latitude is always within
       [-85.05112878, 85.05112878], so the cosines stay positive. */
    double m_per_deg = M_PI * GEO_EARTH_RADIUS / 180.0;
    if (is_box) {
        arg.lat_half = (height_m / 2.0) / m_per_deg;
        double cos_clat = cos(clat * M_PI / 180.0);
        arg.lon_half = cos_clat > 1e-9
            ? (width_m / 2.0) / (m_per_deg * cos_clat) : 180.0;
    } else {
        arg.lat_half = radius_m / m_per_deg;
        double lat_edge = fabs(clat) + arg.lat_half;
        if (lat_edge > 90.0) lat_edge = 90.0;
        double cos_edge = cos(lat_edge * M_PI / 180.0);
        arg.lon_half = cos_edge > 1e-9
            ? radius_m / (m_per_deg * cos_edge) : 180.0;
    }
    if (arg.lat_half > 180.0) arg.lat_half = 180.0;
    if (arg.lon_half > 180.0) arg.lon_half = 180.0;
    /* Geohash-cell pruning: scan only the score ranges of the
       cells covering the shape, instead of decoding every member.
       A member inside the shape sits in one of those cells, so the
       ranges are a superset of the hits and the results are
       unchanged; a shape too large for any cell cover falls back
       to the full scan. The ranges are visited low to high, so a
       COUNT ... ANY search still sees (score, member) order. */
    double ranges[10][2];
    int nranges = geo_cell_ranges(clon, clat, arg.lat_half, arg.lon_half,
                                  ranges);
    if (nranges < 0) {
        zset_foreach(e->zset, geo_collect_cb, &arg);
    } else {
        for (int i = 0; i < nranges && !arg.oom; i++)
            zset_foreach_score_range(e->zset, ranges[i][0], ranges[i][1],
                                     geo_collect_cb, &arg);
    }
    if (arg.oom) {
        for (size_t i = 0; i < arg.n; i++) free(arg.hits[i].member);
        free(arg.hits);
        return -2;
    }
    if (!count_any)
        qsort(arg.hits, arg.n, sizeof(*arg.hits),
              sort_desc ? cmp_geo_hit_desc : cmp_geo_hit_asc);
    if (count >= 0 && (unsigned long long)count < (unsigned long long)arg.n) {
        for (size_t i = (size_t)count; i < arg.n; i++)
            free(arg.hits[i].member);
        arg.n = (size_t)count;
    }
    *hits_out = arg.hits;
    *n_out = arg.n;
    return 0;
}

/* ---------- streams ---------- */

static void stream_entry_free(StreamEntry *en) {
    for (size_t i = 0; i < en->nfields; i++) {
        free(en->fields[i]);
        free(en->values[i]);
    }
    free(en->fields);
    free(en->values);
    memset(en, 0, sizeof(*en));
}

/* Free one consumer group: its name, its consumer names, and the
   consumer name on each pending entry. */
static void stream_group_free(StreamGroup *g) {
    free(g->name);
    for (size_t i = 0; i < g->nconsumers; i++) free(g->consumers[i].name);
    free(g->consumers);
    for (size_t i = 0; i < g->npel; i++) free(g->pel[i].consumer);
    free(g->pel);
    memset(g, 0, sizeof(*g));
}

static void stream_free(Stream *st) {
    if (!st) return;
    for (size_t i = 0; i < st->len; i++) stream_entry_free(&st->entries[i]);
    free(st->entries);
    for (size_t i = 0; i < st->ngroups; i++) stream_group_free(&st->groups[i]);
    free(st->groups);
    free(st);
}

static Stream *stream_new(void) {
    return calloc(1, sizeof(Stream));
}

/* Strict unsigned parse: digits only, no sign, no overflow. */
static int stream_parse_u64(const char *s, size_t n, uint64_t *out) {
    if (n == 0) return 0;
    uint64_t v = 0;
    for (size_t i = 0; i < n; i++) {
        if (s[i] < '0' || s[i] > '9') return 0;
        if (v > (UINT64_MAX - (uint64_t)(s[i] - '0')) / 10) return 0;
        v = v * 10 + (uint64_t)(s[i] - '0');
    }
    *out = v;
    return 1;
}

/* Resolve the ID argument against the stream's top ID. "*" is fully
   automatic; "ms-seq" is explicit; "ms-*" or "ms-" is partial (the
   ms is given, the sequence is automatic). On success *ms_out and
   *seq_out hold the new ID. Returns 0 on success, -3 = not a valid
   stream ID, -4 = the ID is equal to or smaller than the top ID,
   -5 = the ID is 0-0. */
static int stream_resolve_id(const char *id, const Stream *st,
                             uint64_t *ms_out, uint64_t *seq_out) {
    uint64_t last_ms = st ? st->last_ms : 0;
    uint64_t last_seq = st ? st->last_seq : 0;
    int have_top = st && st->len > 0;
    if (strcmp(id, "*") == 0) {
        uint64_t ms = (uint64_t)now_ms();
        if (have_top && ms <= last_ms) {
            *ms_out = last_ms;
            *seq_out = last_seq + 1;
        } else {
            *ms_out = ms;
            *seq_out = 0;
        }
        return 0;
    }
    const char *dash = strchr(id, '-');
    if (!dash) return -3;
    size_t ms_len = (size_t)(dash - id);
    const char *seq_s = dash + 1;
    size_t seq_len = strlen(seq_s);
    uint64_t ms;
    if (!stream_parse_u64(id, ms_len, &ms)) return -3;
    if (seq_len == 0 || strcmp(seq_s, "*") == 0) {
        /* Partial ID: the sequence is automatic for this ms. */
        if (have_top && ms < last_ms) return -4;
        if (have_top && ms == last_ms) {
            *ms_out = ms;
            *seq_out = last_seq + 1;
        } else {
            *ms_out = ms;
            *seq_out = 0;
        }
        return 0;
    }
    uint64_t seq;
    if (!stream_parse_u64(seq_s, seq_len, &seq)) return -3;
    if (ms == 0 && seq == 0) return -5;
    if (have_top && (ms < last_ms || (ms == last_ms && seq <= last_seq)))
        return -4;
    *ms_out = ms;
    *seq_out = seq;
    return 0;
}

int store_xadd(Store *s, const char *key, const char *id,
               char *const *pairs, int nfields, long long maxlen,
               int ref_mode, char *id_out) {
    Entry *e = store_find(s, key, NULL);
    if (e && e->type != ENTRY_STREAM) return -1;
    Stream *st = e ? e->stream : NULL;
    uint64_t ms, seq;
    int rc = stream_resolve_id(id, st, &ms, &seq);
    if (rc != 0) return rc;
    /* Build the entry first, so an OOM leaves the stream untouched. */
    StreamEntry en;
    memset(&en, 0, sizeof(en));
    en.ms = ms;
    en.seq = seq;
    en.cap = (size_t)nfields > 0 ? (size_t)nfields : 1;
    en.fields = malloc(en.cap * sizeof(char *));
    en.values = malloc(en.cap * sizeof(char *));
    if (!en.fields || !en.values) {
        free(en.fields);
        free(en.values);
        return -2;
    }
    for (int i = 0; i < nfields; i++) {
        en.fields[i] = strdup(pairs[2 * i]);
        en.values[i] = strdup(pairs[2 * i + 1]);
        if (!en.fields[i] || !en.values[i]) {
            for (int j = 0; j <= i; j++) {
                free(en.fields[j]);
                free(en.values[j]);
            }
            free(en.fields);
            free(en.values);
            return -2;
        }
        en.nfields++;
    }
    if (!e) {
        if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
            store_resize(s);
        e = calloc(1, sizeof(Entry));
        if (!e) {
            stream_entry_free(&en);
            return -2;
        }
        e->key = strdup(key);
        e->stream = stream_new();
        if (!e->key || !e->stream) {
            entry_free(e);
            stream_entry_free(&en);
            return -2;
        }
        e->type = ENTRY_STREAM;
        e->expire_at = -1;
        entry_access(s, e);
        entry_touch(s, e);
        size_t idx = hash_key(key) % s->cap;
        e->next = s->buckets[idx];
        s->buckets[idx] = e;
        s->count++;
        st = e->stream;
    }
    if (st->len == st->cap) {
        size_t ncap = st->cap ? st->cap * 2 : 8;
        StreamEntry *nen = realloc(st->entries, ncap * sizeof(*nen));
        if (!nen) {
            stream_entry_free(&en);
            return -2;
        }
        st->entries = nen;
        st->cap = ncap;
    }
    st->entries[st->len++] = en;
    st->last_ms = ms;
    st->last_seq = seq;
    /* Every entry ever added counts, including ones a MAXLEN trim
       below takes away again — that is what XINFO STREAM reports
       as entries-added. */
    st->entries_added++;
    /* MAXLEN trims from the front (the oldest entries go first). A
       trim that empties the stream deletes the key, as in Redis, so
       a snapshot or a full sync never has to carry an empty stream. */
    if (maxlen >= 0) {
        stream_trim_front_mode(st, maxlen, ref_mode);
        if (st->len == 0) {
            snprintf(id_out, 48, "%llu-%llu",
                     (unsigned long long)ms, (unsigned long long)seq);
            store_del(s, key);
            return 0;
        }
    }
    entry_access(s, e);
    entry_touch(s, e);
    snprintf(id_out, 48, "%llu-%llu",
             (unsigned long long)ms, (unsigned long long)seq);
    return 0;
}

/* Drop one entry ID from every consumer group's pending list: the
   DELREF half of a trim. A PEL holds each entry ID at most once per
   group, so one removal per group is enough. */
static void stream_pel_remove_id(Stream *st, uint64_t ms, uint64_t seq) {
    for (size_t gi = 0; gi < st->ngroups; gi++) {
        StreamGroup *g = &st->groups[gi];
        for (size_t i = 0; i < g->npel; i++) {
            if (g->pel[i].ms == ms && g->pel[i].seq == seq) {
                free(g->pel[i].consumer);
                memmove(&g->pel[i], &g->pel[i + 1],
                        (g->npel - i - 1) * sizeof(*g->pel));
                g->npel--;
                break;
            }
        }
    }
}

/* Is this entry ID still pending in any consumer group's PEL? An
   entry no group holds pending is acknowledged by every group, so
   it is the only kind an ACKED trim may take. */
static int stream_entry_is_pending(Stream *st, uint64_t ms, uint64_t seq) {
    for (size_t gi = 0; gi < st->ngroups; gi++) {
        StreamGroup *g = &st->groups[gi];
        for (size_t i = 0; i < g->npel; i++) {
            if (g->pel[i].ms == ms && g->pel[i].seq == seq) return 1;
        }
    }
    return 0;
}

/* Drop the oldest entry of a stream, updating the max-deleted-entry
   ID, and, under DELREF, dropping it from every group's pending
   list as well. */
static void stream_drop_front(Stream *st, int ref_mode) {
    uint64_t ms = st->entries[0].ms, seq = st->entries[0].seq;
    st->max_del_ms = ms;
    st->max_del_seq = seq;
    stream_entry_free(&st->entries[0]);
    memmove(&st->entries[0], &st->entries[1],
            (st->len - 1) * sizeof(*st->entries));
    st->len--;
    if (ref_mode == STREAM_TRIM_DELREF)
        stream_pel_remove_id(st, ms, seq);
}

/* Trim a stream from the front (the oldest entries go first) until
   at most maxlen remain; returns how many entries were removed.
   Under ACKED only entries no group still holds pending are taken,
   and the trim stops at the first pending entry, since entries
   leave in ID order. Shared by XADD's MAXLEN and by XTRIM. */
static long long stream_trim_front_mode(Stream *st, long long maxlen,
                                        int ref_mode) {
    long long trimmed = 0;
    while ((long long)st->len > maxlen) {
        if (ref_mode == STREAM_TRIM_ACKED &&
            stream_entry_is_pending(st, st->entries[0].ms,
                                    st->entries[0].seq))
            break;
        stream_drop_front(st, ref_mode);
        trimmed++;
    }
    return trimmed;
}

static long long stream_trim_front(Stream *st, long long maxlen) {
    return stream_trim_front_mode(st, maxlen, STREAM_TRIM_KEEPREF);
}

/* Trim a stream from the front (the oldest entries go first) until
   every remaining entry has an ID at or above (ms, seq); returns
   how many entries were removed. The entries leave in ID order, so
   the last one trimmed is the highest ID trimmed away — that is
   what XINFO STREAM reports as max-deleted-entry-id. Under ACKED
   the trim stops at the first entry still pending in some group.
   The MINID strategy of XTRIM. */
static long long stream_trim_minid(Stream *st, uint64_t ms, uint64_t seq,
                                  int ref_mode) {
    long long trimmed = 0;
    while (st->len > 0 &&
           (st->entries[0].ms < ms ||
            (st->entries[0].ms == ms && st->entries[0].seq < seq))) {
        if (ref_mode == STREAM_TRIM_ACKED &&
            stream_entry_is_pending(st, st->entries[0].ms,
                                    st->entries[0].seq))
            break;
        stream_drop_front(st, ref_mode);
        trimmed++;
    }
    return trimmed;
}

int store_xtrim(Store *s, const char *key, int by_minid, long long maxlen,
                uint64_t min_ms, uint64_t min_seq, int ref_mode,
                long long *trimmed_out) {
    Entry *e = store_find(s, key, NULL);
    if (!e) {
        *trimmed_out = 0;
        return 0;
    }
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    long long trimmed = by_minid
        ? stream_trim_minid(st, min_ms, min_seq, ref_mode)
        : stream_trim_front_mode(st, maxlen, ref_mode);
    *trimmed_out = trimmed;
    if (trimmed == 0) return 0;
    if (st->len == 0) {
        store_del(s, key);
        return 0;
    }
    entry_access(s, e);
    entry_touch(s, e);
    return 0;
}

int stream_foreach(const Stream *st, stream_foreach_fn fn, void *arg) {
    if (!st) return -1;
    for (size_t i = 0; i < st->len; i++) {
        const StreamEntry *en = &st->entries[i];
        int rc = fn(en->ms, en->seq, en->fields, en->values, en->nfields,
                    arg);
        if (rc != 0) return rc;
    }
    return 0;
}

int stream_group_foreach(const Stream *st, stream_group_foreach_fn fn,
                         void *arg) {
    if (!st) return -1;
    for (size_t i = 0; i < st->ngroups; i++) {
        int rc = fn(&st->groups[i], arg);
        if (rc != 0) return rc;
    }
    return 0;
}

int stream_foreach_rev(const Stream *st, stream_foreach_fn fn, void *arg) {
    if (!st) return -1;
    for (size_t i = st->len; i-- > 0;) {
        const StreamEntry *en = &st->entries[i];
        int rc = fn(en->ms, en->seq, en->fields, en->values, en->nfields,
                    arg);
        if (rc != 0) return rc;
    }
    return 0;
}

long long store_xlen(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_STREAM) return -1;
    entry_access(s, e);
    return (long long)e->stream->len;
}

int store_stream_top(Store *s, const char *key, uint64_t *ms_out,
                     uint64_t *seq_out) {
    Entry *e = store_find(s, key, NULL);
    if (!e) {
        *ms_out = 0;
        *seq_out = 0;
        return 0;
    }
    if (e->type != ENTRY_STREAM) return -1;
    entry_access(s, e);
    if (e->stream->len == 0) {
        /* A stream with no entries, which the store never keeps
           around, has top ID 0-0, so every later entry qualifies. */
        *ms_out = 0;
        *seq_out = 0;
        return 0;
    }
    *ms_out = e->stream->last_ms;
    *seq_out = e->stream->last_seq;
    return 0;
}

int stream_parse_bound(const char *s, int is_end, uint64_t *ms_out,
                       uint64_t *seq_out) {
    if (strcmp(s, "-") == 0) {
        *ms_out = 0;
        *seq_out = 0;
        return 0;
    }
    if (strcmp(s, "+") == 0) {
        *ms_out = UINT64_MAX;
        *seq_out = UINT64_MAX;
        return 0;
    }
    const char *dash = strchr(s, '-');
    if (!dash) {
        /* A bare ms: the whole millisecond. A start bound takes the
           first sequence in it, an end bound the last. */
        uint64_t ms;
        if (!stream_parse_u64(s, strlen(s), &ms)) return -1;
        *ms_out = ms;
        *seq_out = is_end ? UINT64_MAX : 0;
        return 0;
    }
    uint64_t ms, seq;
    if (!stream_parse_u64(s, (size_t)(dash - s), &ms)) return -1;
    if (!stream_parse_u64(dash + 1, strlen(dash + 1), &seq)) return -1;
    *ms_out = ms;
    *seq_out = seq;
    return 0;
}

/* One stream entry being collected for an XRANGE reply: a copy of
   the entry, so the reply can be built after the scan. */
struct xrange_collect_arg {
    uint64_t start_ms, start_seq, end_ms, end_seq;
    long long count; /* < 0 means no limit */
    StreamEntry *entries;
    size_t n, cap;
    int oom;
};

/* Copy one visited entry into the collect arg's array (a copy, so
   the reply can be built after the scan). Returns 0 on success,
   -1 = out of memory (sets a->oom). */
static int xrange_collect_copy(struct xrange_collect_arg *a, uint64_t ms,
                               uint64_t seq, char *const *fields,
                               char *const *values, size_t nfields) {
    if (a->n == a->cap) {
        size_t ncap = a->cap ? a->cap * 2 : 8;
        StreamEntry *nen = realloc(a->entries, ncap * sizeof(*nen));
        if (!nen) {
            a->oom = 1;
            return -1;
        }
        a->entries = nen;
        a->cap = ncap;
    }
    StreamEntry *en = &a->entries[a->n];
    memset(en, 0, sizeof(*en));
    en->ms = ms;
    en->seq = seq;
    en->cap = nfields > 0 ? nfields : 1;
    en->fields = malloc(en->cap * sizeof(char *));
    en->values = malloc(en->cap * sizeof(char *));
    if (!en->fields || !en->values) {
        free(en->fields);
        free(en->values);
        a->oom = 1;
        return -1;
    }
    for (size_t i = 0; i < nfields; i++) {
        en->fields[i] = strdup(fields[i]);
        en->values[i] = strdup(values[i]);
        if (!en->fields[i] || !en->values[i]) {
            for (size_t j = 0; j <= i; j++) {
                free(en->fields[j]);
                free(en->values[j]);
            }
            free(en->fields);
            free(en->values);
            a->oom = 1;
            return -1;
        }
        en->nfields++;
    }
    a->n++;
    return 0;
}

static int xrange_collect_cb(uint64_t ms, uint64_t seq, char *const *fields,
                             char *const *values, size_t nfields,
                             void *arg) {
    struct xrange_collect_arg *a = arg;
    if (ms < a->start_ms ||
        (ms == a->start_ms && seq < a->start_seq))
        return 0; /* before the range: skip */
    if (ms > a->end_ms || (ms == a->end_ms && seq > a->end_seq))
        return 1; /* past the range: entries are in ID order, stop */
    if (a->count >= 0 && (long long)a->n >= a->count) return 1;
    return xrange_collect_copy(a, ms, seq, fields, values, nfields);
}

/* The XREVRANGE twin: entries arrive in reverse ID order, so the
   ones above the end are skipped, the ones below the start stop
   the scan, and COUNT takes the highest IDs first. */
static int xrevrange_collect_cb(uint64_t ms, uint64_t seq,
                                char *const *fields, char *const *values,
                                size_t nfields, void *arg) {
    struct xrange_collect_arg *a = arg;
    if (ms > a->end_ms || (ms == a->end_ms && seq > a->end_seq))
        return 0; /* above the range: skip */
    if (ms < a->start_ms ||
        (ms == a->start_ms && seq < a->start_seq))
        return 1; /* below the range: entries are in reverse ID order, stop */
    if (a->count >= 0 && (long long)a->n >= a->count) return 1;
    return xrange_collect_copy(a, ms, seq, fields, values, nfields);
}

int store_xrange(Store *s, const char *key, uint64_t start_ms,
                 uint64_t start_seq, uint64_t end_ms, uint64_t end_seq,
                 long long count, StreamEntry **entries_out,
                 size_t *n_out) {
    *entries_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_STREAM) return -1;
    entry_access(s, e);
    struct xrange_collect_arg arg;
    memset(&arg, 0, sizeof(arg));
    arg.start_ms = start_ms;
    arg.start_seq = start_seq;
    arg.end_ms = end_ms;
    arg.end_seq = end_seq;
    arg.count = count;
    int rc = stream_foreach(e->stream, xrange_collect_cb, &arg);
    if (arg.oom || rc == -1) {
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    *entries_out = arg.entries;
    *n_out = arg.n;
    return 0;
}

int store_xrevrange(Store *s, const char *key, uint64_t start_ms,
                    uint64_t start_seq, uint64_t end_ms, uint64_t end_seq,
                    long long count, StreamEntry **entries_out,
                    size_t *n_out) {
    *entries_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_STREAM) return -1;
    entry_access(s, e);
    struct xrange_collect_arg arg;
    memset(&arg, 0, sizeof(arg));
    arg.start_ms = start_ms;
    arg.start_seq = start_seq;
    arg.end_ms = end_ms;
    arg.end_seq = end_seq;
    arg.count = count;
    int rc = stream_foreach_rev(e->stream, xrevrange_collect_cb, &arg);
    if (arg.oom || rc == -1) {
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    *entries_out = arg.entries;
    *n_out = arg.n;
    return 0;
}

/* ---------- Consumer groups (XGROUP / XREADGROUP / XACK) ---------- */

/* The group with this name on a stream, or NULL. */
static StreamGroup *stream_group_find(Stream *st, const char *name) {
    for (size_t i = 0; i < st->ngroups; i++)
        if (strcmp(st->groups[i].name, name) == 0) return &st->groups[i];
    return NULL;
}

/* Record a consumer on a group if it is not there already (a
   no-op when it is). A new consumer starts with its seen and
   active times at now, so XINFO CONSUMERS reports it as just
   interacted with and just read. Returns 0 on success, -1 = out
   of memory. */
static int stream_group_add_consumer(StreamGroup *g, const char *consumer) {
    for (size_t i = 0; i < g->nconsumers; i++)
        if (strcmp(g->consumers[i].name, consumer) == 0) return 0;
    if (g->nconsumers == g->cap_consumers) {
        size_t ncap = g->cap_consumers ? g->cap_consumers * 2 : 4;
        StreamConsumer *ncon =
            realloc(g->consumers, ncap * sizeof(*ncon));
        if (!ncon) return -1;
        g->consumers = ncon;
        g->cap_consumers = ncap;
    }
    long long now = now_ms();
    g->consumers[g->nconsumers].name = strdup(consumer);
    if (!g->consumers[g->nconsumers].name) return -1;
    g->consumers[g->nconsumers].seen_time = now;
    g->consumers[g->nconsumers].active_time = now;
    g->nconsumers++;
    return 0;
}

/* The consumer with this name on a group, or NULL. */
static StreamConsumer *stream_group_find_consumer(StreamGroup *g,
                                                  const char *consumer) {
    for (size_t i = 0; i < g->nconsumers; i++)
        if (strcmp(g->consumers[i].name, consumer) == 0)
            return &g->consumers[i];
    return NULL;
}

/* Mark a consumer as having just interacted with the server — an
   XREADGROUP or XCLAIM attempt — and, when it actually got
   entries back (`active`), as having just successfully read. A
   consumer that does not exist yet is left alone: the add that
   creates it stamps both times with now. */
static void stream_group_consumer_seen(StreamGroup *g, const char *consumer,
                                       int active) {
    StreamConsumer *c = stream_group_find_consumer(g, consumer);
    if (!c) return;
    long long now = now_ms();
    c->seen_time = now;
    if (active) c->active_time = now;
}

/* The PEL entry for this ID, or NULL when the entry is not
   pending. */
static StreamPending *stream_pel_find(StreamGroup *g, uint64_t ms,
                                      uint64_t seq) {
    for (size_t i = 0; i < g->npel; i++)
        if (g->pel[i].ms == ms && g->pel[i].seq == seq) return &g->pel[i];
    return NULL;
}

/* Record a delivery in the PEL: a fresh entry gets count 1 and the
   current time, one already pending gets its count bumped, its
   time refreshed, and its owner moved to this consumer. Returns 0
   on success, -1 = out of memory. */
static int stream_pel_deliver(StreamGroup *g, uint64_t ms, uint64_t seq,
                              const char *consumer) {
    StreamPending *p = stream_pel_find(g, ms, seq);
    if (p) {
        if (strcmp(p->consumer, consumer) != 0) {
            char *nc = strdup(consumer);
            if (!nc) return -1;
            free(p->consumer);
            p->consumer = nc;
        }
        p->delivery_time = now_ms();
        p->delivery_count++;
        return 0;
    }
    if (g->npel == g->cap_pel) {
        size_t ncap = g->cap_pel ? g->cap_pel * 2 : 8;
        StreamPending *npel = realloc(g->pel, ncap * sizeof(*npel));
        if (!npel) return -1;
        g->pel = npel;
        g->cap_pel = ncap;
    }
    StreamPending *np = &g->pel[g->npel];
    memset(np, 0, sizeof(*np));
    np->ms = ms;
    np->seq = seq;
    np->consumer = strdup(consumer);
    if (!np->consumer) return -1;
    np->delivery_time = now_ms();
    np->delivery_count = 1;
    g->npel++;
    return 0;
}

/* Record a pending entry with the delivery time and count a
   snapshot recorded, instead of "now" and 1 as stream_pel_deliver
   does. Used only by store_xgroup_restore. Returns 0 on success,
   -1 = the ID is already pending (a duplicate in the snapshot),
   -2 = out of memory. */
static int stream_pel_restore(StreamGroup *g, uint64_t ms, uint64_t seq,
                              const char *consumer, long long delivery_time,
                              long long delivery_count) {
    if (stream_pel_find(g, ms, seq)) return -1;
    if (g->npel == g->cap_pel) {
        size_t ncap = g->cap_pel ? g->cap_pel * 2 : 8;
        StreamPending *npel = realloc(g->pel, ncap * sizeof(*npel));
        if (!npel) return -2;
        g->pel = npel;
        g->cap_pel = ncap;
    }
    StreamPending *np = &g->pel[g->npel];
    memset(np, 0, sizeof(*np));
    np->ms = ms;
    np->seq = seq;
    np->consumer = strdup(consumer);
    if (!np->consumer) return -2;
    np->delivery_time = delivery_time;
    np->delivery_count = delivery_count;
    g->npel++;
    return 0;
}

int store_xgroup_create(Store *s, const char *key, const char *group,
                        uint64_t ms, uint64_t seq, int mkstream) {
    Entry *e = store_find(s, key, NULL);
    if (e && e->type != ENTRY_STREAM) return -1;
    if (!e && !mkstream) return -4;
    if (!e) {
        /* MKSTREAM: create the empty stream first, the same way
           XADD creates its entry, so the group has a stream to
           live on. */
        if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
            store_resize(s);
        e = calloc(1, sizeof(Entry));
        if (!e) return -2;
        e->key = strdup(key);
        e->stream = stream_new();
        if (!e->key || !e->stream) {
            entry_free(e);
            return -2;
        }
        e->type = ENTRY_STREAM;
        e->expire_at = -1;
        entry_access(s, e);
        entry_touch(s, e);
        size_t idx = hash_key(key) % s->cap;
        e->next = s->buckets[idx];
        s->buckets[idx] = e;
        s->count++;
    }
    Stream *st = e->stream;
    if (stream_group_find(st, group)) return -3;
    if (st->ngroups == st->cap_groups) {
        size_t ncap = st->cap_groups ? st->cap_groups * 2 : 4;
        StreamGroup *ng = realloc(st->groups, ncap * sizeof(*ng));
        if (!ng) return -2;
        st->groups = ng;
        st->cap_groups = ncap;
    }
    StreamGroup *g = &st->groups[st->ngroups];
    memset(g, 0, sizeof(*g));
    g->name = strdup(group);
    if (!g->name) return -2;
    g->last_ms = ms;
    g->last_seq = seq;
    /* -1: the group has never read, so XINFO GROUPS reports its
       entries-read as nil until a `>` read delivers something. */
    g->entries_read = -1;
    st->ngroups++;
    entry_access(s, e);
    entry_touch(s, e);
    return 0;
}

int store_xgroup_setid(Store *s, const char *key, const char *group,
                       uint64_t ms, uint64_t seq, long long entries_read) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    StreamGroup *g = stream_group_find(e->stream, group);
    if (!g) return -3;
    if (g->last_ms == ms && g->last_seq == seq &&
        (entries_read < 0 || entries_read == g->entries_read)) return 0;
    g->last_ms = ms;
    g->last_seq = seq;
    if (entries_read >= 0) g->entries_read = entries_read;
    entry_access(s, e);
    entry_touch(s, e);
    return 1;
}

/* XGROUP DESTROY: drop a whole consumer group — its cursor, its
   consumers and its pending list — from a stream. The stream and
   its entries survive. A real destroy bumps the version (a WATCH
   on the key is invalidated) and the caller logs it; destroying a
   group that does not exist changes nothing, so it bumps no
   version and is not logged. Returns 1 when a group was destroyed,
   0 when there was no such group, -1 = the key holds a non-stream
   value, -3 = no such key. */
int store_xgroup_destroy(Store *s, const char *key, const char *group) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    size_t idx = st->ngroups;
    for (size_t i = 0; i < st->ngroups; i++)
        if (strcmp(st->groups[i].name, group) == 0) { idx = i; break; }
    if (idx == st->ngroups) return 0;
    stream_group_free(&st->groups[idx]);
    /* Compact the array: the freed slot is now zeroed, so shift
       the tail down over it. */
    memmove(&st->groups[idx], &st->groups[idx + 1],
            (st->ngroups - idx - 1) * sizeof(*st->groups));
    st->ngroups--;
    entry_access(s, e);
    entry_touch(s, e);
    return 1;
}

/* XGROUP DELCONSUMER: drop one consumer from a group. The
   consumer's pending entries go with it — real Redis deletes
   them too, so they become unclaimable rather than staying
   pending for another consumer to claim; the reply is how many
   pending entries the consumer had. The group, its cursor, the
   other consumers and their pending entries all survive. */
long long store_xgroup_delconsumer(Store *s, const char *key,
                                   const char *group,
                                   const char *consumer) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    size_t cidx = g->nconsumers;
    for (size_t i = 0; i < g->nconsumers; i++)
        if (strcmp(g->consumers[i].name, consumer) == 0) { cidx = i; break; }
    if (cidx == g->nconsumers) return -4;
    /* Drop the consumer's pending entries first, counting them,
       then the consumer's name. PEL entries are in ID order, so
       a compacting scan keeps the survivors in order. */
    long long removed = 0;
    size_t w = 0;
    for (size_t i = 0; i < g->npel; i++) {
        if (strcmp(g->pel[i].consumer, consumer) == 0) {
            free(g->pel[i].consumer);
            removed++;
        } else {
            if (w != i) g->pel[w] = g->pel[i];
            w++;
        }
    }
    g->npel = w;
    free(g->consumers[cidx].name);
    memmove(&g->consumers[cidx], &g->consumers[cidx + 1],
            (g->nconsumers - cidx - 1) * sizeof(*g->consumers));
    g->nconsumers--;
    entry_access(s, e);
    entry_touch(s, e);
    return removed;
}

/* XGROUP CREATECONSUMER: create a consumer on a group, so it
   exists before it ever reads — as in real Redis, a consumer
   otherwise comes into being only when it first reads. The
   consumer holds no pending entries until a `>` read delivers
   some to it. */
int store_xgroup_createconsumer(Store *s, const char *key,
                                const char *group, const char *consumer) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    StreamGroup *g = stream_group_find(e->stream, group);
    if (!g) return -3;
    for (size_t i = 0; i < g->nconsumers; i++)
        if (strcmp(g->consumers[i].name, consumer) == 0) return 0;
    if (stream_group_add_consumer(g, consumer) != 0) return -2;
    entry_access(s, e);
    entry_touch(s, e);
    return 1;
}

int store_xgroup_restore(Store *s, const char *key, const char *group,
                         uint64_t last_ms, uint64_t last_seq,
                         long long entries_read,
                         char *const *consumers, size_t nconsumers,
                         const long long *seen_times,
                         const long long *active_times,
                         const StreamPending *pel, size_t npel) {
    /* Create the group with its recorded cursor first; the checks
       (wrong type, group exists, stream missing) are the same as
       XGROUP CREATE's, and a load into a fresh store meets none
       of them. A failed consumer or PEL copy leaves a half-built
       group behind, which the loader treats as a corrupt snapshot
       and the next load overwrites; a snapshot the writer produced
       never hits it. */
    int rc = store_xgroup_create(s, key, group, last_ms, last_seq, 0);
    if (rc != 0) return rc;
    Entry *e = store_find(s, key, NULL);
    StreamGroup *g = stream_group_find(e->stream, group);
    /* The recorded read count, or -1 for a group that never read
       (a snapshot older than the counter keeps nil, as in Redis
       for a group created before 7.0). */
    g->entries_read = entries_read;
    for (size_t i = 0; i < nconsumers; i++) {
        if (stream_group_add_consumer(g, consumers[i]) != 0) return -2;
        /* A snapshot that recorded the consumer's times (format
           version 6) restores them, so XINFO CONSUMERS reports
           the idle/inactive times the consumer had when saved;
           an older snapshot stamps both with now, as before. */
        if (seen_times && active_times) {
            StreamConsumer *c = stream_group_find_consumer(g, consumers[i]);
            if (c) {
                c->seen_time = seen_times[i];
                c->active_time = active_times[i];
            }
        }
    }
    for (size_t i = 0; i < npel; i++) {
        rc = stream_pel_restore(g, pel[i].ms, pel[i].seq, pel[i].consumer,
                                pel[i].delivery_time,
                                pel[i].delivery_count);
        if (rc != 0) return -2;
    }
    return 0;
}

int store_xreadgroup(Store *s, const char *key, const char *group,
                     const char *consumer, int new_only, uint64_t ms,
                     uint64_t seq, long long count,
                     StreamEntry **entries_out, size_t *n_out) {
    *entries_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    entry_access(s, e);
    /* The consumer attempted to interact, whether or not the read
       returns anything — XINFO CONSUMERS reports the time since
       this as `idle`. A consumer that does not exist yet is
       created below with both times at now, so the touch is a
       no-op for it here. */
    stream_group_consumer_seen(g, consumer, 0);
    /* Collect the entries first, so a copy failure leaves the
       group untouched; delivery tracking is applied after the
       scan, only for the entries actually returned. */
    struct xrange_collect_arg arg;
    memset(&arg, 0, sizeof(arg));
    arg.count = -1;
    for (size_t i = 0; i < st->len; i++) {
        const StreamEntry *en = &st->entries[i];
        if (new_only) {
            /* After the cursor: the cursor is the last ID
               delivered, so anything above it is new. */
            if (en->ms < g->last_ms ||
                (en->ms == g->last_ms && en->seq <= g->last_seq))
                continue;
        } else {
            /* Pending for this consumer, after the bound, and
               still in the stream (a trimmed entry is skipped). */
            if (en->ms < ms || (en->ms == ms && en->seq <= seq))
                continue;
            StreamPending *p = stream_pel_find(g, en->ms, en->seq);
            if (!p || strcmp(p->consumer, consumer) != 0) continue;
        }
        if (count >= 0 && (long long)arg.n >= count) break;
        if (xrange_collect_copy(&arg, en->ms, en->seq, en->fields,
                                en->values, en->nfields) != 0)
            break;
    }
    if (arg.oom) {
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    if (arg.n == 0) {
        free(arg.entries);
        /* A new consumer still comes into being on an empty read,
           as in Redis, so a later pending read finds it. */
        if (stream_group_add_consumer(g, consumer) != 0) return -2;
        return 0;
    }
    if (new_only) {
        /* Deliver: PEL entries for what is returned, the cursor
           moved to the last ID delivered. A `>` read is the only
           thing that counts towards the group's entries-read: a
           pending re-read below does not. The first delivery
           moves the counter from -1 (never read) to the count. */
        for (size_t i = 0; i < arg.n; i++) {
            if (stream_pel_deliver(g, arg.entries[i].ms,
                                   arg.entries[i].seq, consumer) != 0) {
                stream_entries_free(arg.entries, arg.n);
                return -2;
            }
        }
        g->last_ms = arg.entries[arg.n - 1].ms;
        g->last_seq = arg.entries[arg.n - 1].seq;
        if (g->entries_read < 0) g->entries_read = 0;
        g->entries_read += (long long)arg.n;
        entry_touch(s, e);
    }
    if (stream_group_add_consumer(g, consumer) != 0) {
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    /* The read delivered entries, so the consumer successfully
       read — XINFO CONSUMERS reports the time since this as
       `inactive`. */
    stream_group_consumer_seen(g, consumer, 1);
    *entries_out = arg.entries;
    *n_out = arg.n;
    return 0;
}

long long store_xack(Store *s, const char *key, const char *group,
                     const uint64_t *ms, const uint64_t *seq, size_t n) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    entry_access(s, e);
    long long removed = 0;
    for (size_t k = 0; k < n; k++) {
        for (size_t i = 0; i < g->npel; i++) {
            if (g->pel[i].ms == ms[k] && g->pel[i].seq == seq[k]) {
                free(g->pel[i].consumer);
                memmove(&g->pel[i], &g->pel[i + 1],
                        (g->npel - i - 1) * sizeof(*g->pel));
                g->npel--;
                removed++;
                break;
            }
        }
    }
    if (removed > 0) entry_touch(s, e);
    return removed;
}

long long store_xdel(Store *s, const char *key, const uint64_t *ms,
                     const uint64_t *seq, size_t n) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    entry_access(s, e);
    long long deleted = 0;
    for (size_t k = 0; k < n; k++) {
        for (size_t i = 0; i < st->len; i++) {
            if (st->entries[i].ms == ms[k] && st->entries[i].seq == seq[k]) {
                /* The highest ID deleted becomes the stream's
                   max-deleted-entry-id, as XINFO STREAM reports
                   it; a repeated ID is already gone, so it
                   counts for nothing. */
                if (ms[k] > st->max_del_ms ||
                    (ms[k] == st->max_del_ms && seq[k] > st->max_del_seq)) {
                    st->max_del_ms = ms[k];
                    st->max_del_seq = seq[k];
                }
                stream_entry_free(&st->entries[i]);
                memmove(&st->entries[i], &st->entries[i + 1],
                        (st->len - i - 1) * sizeof(*st->entries));
                st->len--;
                deleted++;
                break;
            }
        }
    }
    /* The key survives even when the stream is now empty, as in
       Redis: its top ID and consumer groups stay put, so a later
       XADD keeps sequencing from the same top ID. */
    if (deleted > 0) entry_touch(s, e);
    return deleted;
}

/* Claim one pending entry for a consumer: an entry already in the
   PEL gets its owner moved, its delivery time set and its delivery
   count bumped (or set to retrycount when that is >= 0); one that
   is not pending yet (a FORCE claim) is inserted in ID order with
   count 1 (or retrycount). Returns 0 on success, -1 = out of
   memory. */
static int stream_pel_claim(StreamGroup *g, uint64_t ms, uint64_t seq,
                            const char *consumer, long long delivery_time,
                            long long retrycount) {
    StreamPending *p = stream_pel_find(g, ms, seq);
    if (p) {
        if (strcmp(p->consumer, consumer) != 0) {
            char *nc = strdup(consumer);
            if (!nc) return -1;
            free(p->consumer);
            p->consumer = nc;
        }
        p->delivery_time = delivery_time;
        p->delivery_count =
            retrycount >= 0 ? retrycount : p->delivery_count + 1;
        return 0;
    }
    if (g->npel == g->cap_pel) {
        size_t ncap = g->cap_pel ? g->cap_pel * 2 : 8;
        StreamPending *npel = realloc(g->pel, ncap * sizeof(*npel));
        if (!npel) return -1;
        g->pel = npel;
        g->cap_pel = ncap;
    }
    /* Insert in ID order, so XPENDING still walks the PEL lowest
       first even when a FORCE claim lands out of order. */
    size_t at = g->npel;
    while (at > 0 && (g->pel[at - 1].ms > ms ||
                      (g->pel[at - 1].ms == ms && g->pel[at - 1].seq > seq)))
        at--;
    memmove(&g->pel[at + 1], &g->pel[at],
            (g->npel - at) * sizeof(*g->pel));
    StreamPending *np = &g->pel[at];
    memset(np, 0, sizeof(*np));
    np->ms = ms;
    np->seq = seq;
    np->consumer = strdup(consumer);
    if (!np->consumer) {
        /* Roll the hole back out: the PEL must stay contiguous. */
        memmove(&g->pel[at], &g->pel[at + 1],
                (g->npel - at) * sizeof(*g->pel));
        return -1;
    }
    np->delivery_time = delivery_time;
    np->delivery_count = retrycount >= 0 ? retrycount : 1;
    g->npel++;
    return 0;
}

int store_xclaim(Store *s, const char *key, const char *group,
                 const char *consumer, long long min_idle_ms,
                 const uint64_t *ms, const uint64_t *seq, size_t n,
                 int force, long long retrycount, long long delivery_time,
                 StreamEntry **entries_out, size_t *n_out) {
    *entries_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    entry_access(s, e);
    long long now = now_ms();
    /* The consumer attempted to interact — XINFO CONSUMERS
       reports the time since this as `idle`. A claim is not a
       read, so `inactive` (time since the last successful read)
       is left alone. */
    stream_group_consumer_seen(g, consumer, 0);
    /* Pass 1: decide which IDs are claimable and copy their entries,
       so a copy failure leaves the group untouched; the claims are
       applied in pass 2, only for the entries actually returned. */
    struct xrange_collect_arg arg;
    memset(&arg, 0, sizeof(arg));
    arg.count = -1;
    for (size_t k = 0; k < n; k++) {
        /* Already claimed once in this call: skip the repeat. */
        int dup = 0;
        for (size_t j = 0; j < arg.n; j++)
            if (arg.entries[j].ms == ms[k] && arg.entries[j].seq == seq[k]) {
                dup = 1;
                break;
            }
        if (dup) continue;
        /* The entry must still be in the stream: a trimmed or
           never-added ID is not claimed. */
        const StreamEntry *en = NULL;
        for (size_t i = 0; i < st->len; i++)
            if (st->entries[i].ms == ms[k] && st->entries[i].seq == seq[k]) {
                en = &st->entries[i];
                break;
            }
        if (!en) continue;
        StreamPending *p = stream_pel_find(g, ms[k], seq[k]);
        if (p) {
            /* Idle long enough, or forced: claimable. A delivery
               time in the future reads as a negative idle, so it
               is not claimable without FORCE. */
            if (now - p->delivery_time < min_idle_ms && !force) continue;
        } else if (!force) {
            continue;
        }
        if (xrange_collect_copy(&arg, en->ms, en->seq, en->fields,
                                en->values, en->nfields) != 0)
            break;
    }
    if (arg.oom) {
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    if (arg.n == 0) {
        free(arg.entries);
        return 0;
    }
    for (size_t i = 0; i < arg.n; i++) {
        if (stream_pel_claim(g, arg.entries[i].ms, arg.entries[i].seq,
                             consumer, delivery_time, retrycount) != 0) {
            stream_entries_free(arg.entries, arg.n);
            return -2;
        }
    }
    if (stream_group_add_consumer(g, consumer) != 0) {
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    entry_touch(s, e);
    *entries_out = arg.entries;
    *n_out = arg.n;
    return 0;
}

int store_xautoclaim(Store *s, const char *key, const char *group,
                     const char *consumer, long long min_idle_ms,
                     uint64_t start_ms, uint64_t start_seq,
                     long long count, int justid,
                     StreamEntry **entries_out, size_t *n_out,
                     uint64_t **deleted_ms_out, uint64_t **deleted_seq_out,
                     size_t *ndeleted_out,
                     uint64_t *next_ms_out, uint64_t *next_seq_out) {
    *entries_out = NULL;
    *n_out = 0;
    *deleted_ms_out = NULL;
    *deleted_seq_out = NULL;
    *ndeleted_out = 0;
    *next_ms_out = 0;
    *next_seq_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    entry_access(s, e);
    long long now = now_ms();
    /* The consumer attempted to interact — XINFO CONSUMERS
       reports the time since this as `idle`. A claim is not a
       read, so `inactive` is left alone. */
    stream_group_consumer_seen(g, consumer, 0);
    /* Pass 1: decide what the sweep does, without touching the
       PEL, so a copy failure leaves the group untouched. The PEL
       is in ID order, so the sweep walks it from the first entry
       at or above `start`. */
    struct xrange_collect_arg arg;
    memset(&arg, 0, sizeof(arg));
    arg.count = -1;
    uint64_t *dms = NULL, *dseq = NULL;
    size_t ndel = 0, capdel = 0;
    long long scanned = 0;
    long long scan_cap = count * 10;
    size_t next_i = g->npel; /* first PEL entry the sweep did not reach */
    int hit_limit = 0;
    for (size_t i = 0; i < g->npel; i++) {
        if (g->pel[i].ms < start_ms ||
            (g->pel[i].ms == start_ms && g->pel[i].seq < start_seq))
            continue;
        if (scanned >= scan_cap || (long long)arg.n >= count) {
            next_i = i;
            hit_limit = 1;
            break;
        }
        scanned++;
        uint64_t ms = g->pel[i].ms, seq = g->pel[i].seq;
        /* The entry must still be in the stream: one trimmed or
           XDELed away is reported as deleted and dropped from the
           PEL, and does not count against COUNT. */
        const StreamEntry *en = NULL;
        for (size_t j = 0; j < st->len; j++)
            if (st->entries[j].ms == ms && st->entries[j].seq == seq) {
                en = &st->entries[j];
                break;
            }
        if (!en) {
            if (ndel == capdel) {
                size_t ncap = capdel ? capdel * 2 : 8;
                uint64_t *ndms = realloc(dms, ncap * sizeof(*ndms));
                uint64_t *ndseq = realloc(dseq, ncap * sizeof(*ndseq));
                if (!ndms || !ndseq) {
                    /* A failed realloc leaves its array live; a
                       successful one already consumed its array,
                       so free each side exactly once. */
                    free(ndms);
                    free(ndseq);
                    if (!ndms) free(dms);
                    if (!ndseq) free(dseq);
                    stream_entries_free(arg.entries, arg.n);
                    return -2;
                }
                dms = ndms;
                dseq = ndseq;
                capdel = ncap;
            }
            dms[ndel] = ms;
            dseq[ndel] = seq;
            ndel++;
            continue;
        }
        /* Idle strictly longer than min-idle-time, as in Redis:
           an entry idle exactly that long is filtered out. */
        if (now - g->pel[i].delivery_time <= min_idle_ms) continue;
        if (xrange_collect_copy(&arg, en->ms, en->seq, en->fields,
                                en->values, en->nfields) != 0)
            break;
    }
    if (arg.oom) {
        free(dms);
        free(dseq);
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    if (hit_limit) {
        *next_ms_out = g->pel[next_i].ms;
        *next_seq_out = g->pel[next_i].seq;
    }
    /* Pass 2: apply the decisions. Deleted entries leave this
       group's PEL; claimed entries move to this consumer, their
       delivery time set to now and their count bumped — or left
       alone under JUSTID, as in Redis. */
    for (size_t k = 0; k < ndel; k++) {
        for (size_t i = 0; i < g->npel; i++) {
            if (g->pel[i].ms == dms[k] && g->pel[i].seq == dseq[k]) {
                free(g->pel[i].consumer);
                memmove(&g->pel[i], &g->pel[i + 1],
                        (g->npel - i - 1) * sizeof(*g->pel));
                g->npel--;
                break;
            }
        }
    }
    for (size_t i = 0; i < arg.n; i++) {
        long long retry = -1;
        if (justid) {
            StreamPending *p = stream_pel_find(g, arg.entries[i].ms,
                                               arg.entries[i].seq);
            if (p) retry = p->delivery_count;
        }
        if (stream_pel_claim(g, arg.entries[i].ms, arg.entries[i].seq,
                             consumer, now, retry) != 0) {
            free(dms);
            free(dseq);
            stream_entries_free(arg.entries, arg.n);
            return -2;
        }
    }
    if (arg.n > 0 && stream_group_add_consumer(g, consumer) != 0) {
        free(dms);
        free(dseq);
        stream_entries_free(arg.entries, arg.n);
        return -2;
    }
    if (arg.n > 0 || ndel > 0) entry_touch(s, e);
    *entries_out = arg.entries;
    *n_out = arg.n;
    *deleted_ms_out = dms;
    *deleted_seq_out = dseq;
    *ndeleted_out = ndel;
    return 0;
}

void stream_pending_info_free(StreamPendingInfo *infos, size_t n) {
    if (!infos) return;
    for (size_t i = 0; i < n; i++) free(infos[i].consumer);
    free(infos);
}

void stream_consumer_counts_free(StreamConsumerCount *counts, size_t n) {
    if (!counts) return;
    for (size_t i = 0; i < n; i++) free(counts[i].consumer);
    free(counts);
}

int store_xpending_summary(Store *s, const char *key, const char *group,
                           long long *total_out, uint64_t *min_ms,
                           uint64_t *min_seq, uint64_t *max_ms,
                           uint64_t *max_seq,
                           StreamConsumerCount **counts_out,
                           size_t *ncounts_out) {
    *counts_out = NULL;
    *ncounts_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    entry_access(s, e);
    *total_out = (long long)g->npel;
    /* The PEL is kept in ID order, so the first and last entries
       are the lowest and highest pending IDs. */
    if (g->npel > 0) {
        *min_ms = g->pel[0].ms;
        *min_seq = g->pel[0].seq;
        *max_ms = g->pel[g->npel - 1].ms;
        *max_seq = g->pel[g->npel - 1].seq;
    } else {
        *min_ms = *min_seq = *max_ms = *max_seq = 0;
    }
    /* Per-consumer counts, in the order the consumers first read,
       leaving out consumers with nothing pending. */
    StreamConsumerCount *counts = NULL;
    size_t n = 0, cap = 0;
    for (size_t ci = 0; ci < g->nconsumers; ci++) {
        long long c = 0;
        for (size_t i = 0; i < g->npel; i++)
            if (strcmp(g->pel[i].consumer, g->consumers[ci].name) == 0) c++;
        if (c == 0) continue;
        if (n == cap) {
            size_t ncap = cap ? cap * 2 : 4;
            StreamConsumerCount *nc =
                realloc(counts, ncap * sizeof(*nc));
            if (!nc) {
                stream_consumer_counts_free(counts, n);
                return -2;
            }
            counts = nc;
            cap = ncap;
        }
        counts[n].consumer = strdup(g->consumers[ci].name);
        if (!counts[n].consumer) {
            stream_consumer_counts_free(counts, n);
            return -2;
        }
        counts[n].count = c;
        n++;
    }
    *counts_out = counts;
    *ncounts_out = n;
    return 0;
}

int store_xpending_range(Store *s, const char *key, const char *group,
                         uint64_t start_ms, uint64_t start_seq,
                         uint64_t end_ms, uint64_t end_seq,
                         long long count, const char *consumer,
                         StreamPendingInfo **infos_out, size_t *n_out) {
    *infos_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    entry_access(s, e);
    long long now = now_ms();
    StreamPendingInfo *infos = NULL;
    size_t n = 0, cap = 0;
    /* The PEL is in ID order, so the scan can stop at the first
       entry past the end bound. */
    for (size_t i = 0; i < g->npel; i++) {
        StreamPending *p = &g->pel[i];
        if (p->ms < start_ms ||
            (p->ms == start_ms && p->seq < start_seq))
            continue;
        if (p->ms > end_ms || (p->ms == end_ms && p->seq > end_seq))
            break;
        if (consumer && strcmp(p->consumer, consumer) != 0) continue;
        if (count >= 0 && (long long)n >= count) break;
        if (n == cap) {
            size_t ncap = cap ? cap * 2 : 8;
            StreamPendingInfo *ni = realloc(infos, ncap * sizeof(*ni));
            if (!ni) {
                stream_pending_info_free(infos, n);
                return -2;
            }
            infos = ni;
            cap = ncap;
        }
        infos[n].ms = p->ms;
        infos[n].seq = p->seq;
        infos[n].consumer = strdup(p->consumer);
        if (!infos[n].consumer) {
            stream_pending_info_free(infos, n);
            return -2;
        }
        long long idle = now - p->delivery_time;
        infos[n].idle_ms = idle < 0 ? 0 : idle;
        infos[n].delivery_count = p->delivery_count;
        n++;
    }
    *infos_out = infos;
    *n_out = n;
    return 0;
}

void stream_consumer_info_free(StreamConsumerInfo *infos, size_t n) {
    if (!infos) return;
    for (size_t i = 0; i < n; i++) free(infos[i].consumer);
    free(infos);
}

int store_xinfo_consumers(Store *s, const char *key, const char *group,
                          StreamConsumerInfo **infos_out, size_t *n_out) {
    *infos_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    StreamGroup *g = stream_group_find(st, group);
    if (!g) return -3;
    entry_access(s, e);
    /* One "now" for the whole reply, so the idle and inactive
       times are consistent with each other. */
    long long now = now_ms();
    StreamConsumerInfo *infos =
        calloc(g->nconsumers ? g->nconsumers : 1, sizeof(*infos));
    if (!infos) return -2;
    for (size_t i = 0; i < g->nconsumers; i++) {
        infos[i].consumer = strdup(g->consumers[i].name);
        if (!infos[i].consumer) {
            stream_consumer_info_free(infos, i);
            return -2;
        }
        long long pending = 0;
        for (size_t j = 0; j < g->npel; j++)
            if (strcmp(g->pel[j].consumer, g->consumers[i].name) == 0)
                pending++;
        infos[i].pending = pending;
        /* A time in the future (a clock step, or a snapshot
           restored with times from another machine) reads as 0,
           as XPENDING's idle does. */
        long long idle = now - g->consumers[i].seen_time;
        long long inactive = now - g->consumers[i].active_time;
        infos[i].idle_ms = idle < 0 ? 0 : idle;
        infos[i].inactive_ms = inactive < 0 ? 0 : inactive;
    }
    *infos_out = infos;
    *n_out = g->nconsumers;
    return 0;
}

/* Copy one stream entry, field/value pairs included, into a
   zeroed destination. Returns 0 on success, -1 = out of memory
   (the destination is left zeroed). */
static int stream_entry_dup(StreamEntry *dst, const StreamEntry *src) {
    memset(dst, 0, sizeof(*dst));
    dst->ms = src->ms;
    dst->seq = src->seq;
    dst->cap = src->nfields ? src->nfields : 1;
    dst->fields = malloc(dst->cap * sizeof(char *));
    dst->values = malloc(dst->cap * sizeof(char *));
    if (!dst->fields || !dst->values) {
        free(dst->fields);
        free(dst->values);
        memset(dst, 0, sizeof(*dst));
        return -1;
    }
    for (size_t i = 0; i < src->nfields; i++) {
        dst->fields[i] = strdup(src->fields[i]);
        dst->values[i] = strdup(src->values[i]);
        if (!dst->fields[i] || !dst->values[i]) {
            for (size_t j = 0; j <= i; j++) {
                free(dst->fields[j]);
                free(dst->values[j]);
            }
            free(dst->fields);
            free(dst->values);
            memset(dst, 0, sizeof(*dst));
            return -1;
        }
        dst->nfields++;
    }
    return 0;
}

int store_xinfo_stream(Store *s, const char *key, StreamInfo *info_out) {
    memset(info_out, 0, sizeof(*info_out));
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    entry_access(s, e);
    info_out->length = (long long)st->len;
    info_out->last_ms = st->last_ms;
    info_out->last_seq = st->last_seq;
    info_out->max_del_ms = st->max_del_ms;
    info_out->max_del_seq = st->max_del_seq;
    info_out->entries_added = st->entries_added;
    info_out->ngroups = (long long)st->ngroups;
    if (st->len == 0) return 0;
    if (stream_entry_dup(&info_out->first, &st->entries[0]) != 0)
        return -2;
    if (stream_entry_dup(&info_out->last,
                         &st->entries[st->len - 1]) != 0) {
        stream_entry_free(&info_out->first);
        return -2;
    }
    return 0;
}

void stream_info_free(StreamInfo *info) {
    if (!info) return;
    stream_entry_free(&info->first);
    stream_entry_free(&info->last);
}

int store_xinfo_groups(Store *s, const char *key,
                       StreamGroupInfo **infos_out, size_t *n_out) {
    *infos_out = NULL;
    *n_out = 0;
    Entry *e = store_find(s, key, NULL);
    if (!e) return 0; /* no such key: an empty array, as in Redis */
    if (e->type != ENTRY_STREAM) return -1;
    Stream *st = e->stream;
    entry_access(s, e);
    StreamGroupInfo *infos =
        calloc(st->ngroups ? st->ngroups : 1, sizeof(*infos));
    if (!infos) return -2;
    for (size_t i = 0; i < st->ngroups; i++) {
        StreamGroup *g = &st->groups[i];
        infos[i].name = strdup(g->name);
        if (!infos[i].name) {
            stream_group_info_free(infos, i);
            return -2;
        }
        infos[i].consumers = (long long)g->nconsumers;
        infos[i].pending = (long long)g->npel;
        infos[i].last_ms = g->last_ms;
        infos[i].last_seq = g->last_seq;
        infos[i].entries_read = g->entries_read;
    }
    *infos_out = infos;
    *n_out = st->ngroups;
    return 0;
}

void stream_group_info_free(StreamGroupInfo *infos, size_t n) {
    if (!infos) return;
    for (size_t i = 0; i < n; i++) free(infos[i].name);
    free(infos);
}

int store_stream_ensure(Store *s, const char *key) {
    Entry *e = store_find(s, key, NULL);
    if (e) return e->type == ENTRY_STREAM ? 0 : -1;
    if (s->count * LOAD_FACTOR_DEN > s->cap * LOAD_FACTOR_NUM)
        store_resize(s);
    e = calloc(1, sizeof(Entry));
    if (!e) return -2;
    e->key = strdup(key);
    e->stream = stream_new();
    if (!e->key || !e->stream) {
        entry_free(e);
        return -2;
    }
    e->type = ENTRY_STREAM;
    e->expire_at = -1;
    entry_access(s, e);
    entry_touch(s, e);
    size_t idx = hash_key(key) % s->cap;
    e->next = s->buckets[idx];
    s->buckets[idx] = e;
    s->count++;
    return 0;
}

int store_stream_set_counters(Store *s, const char *key,
                              unsigned long long entries_added,
                              uint64_t max_ms, uint64_t max_seq) {
    Entry *e = store_find(s, key, NULL);
    if (!e) return -3;
    if (e->type != ENTRY_STREAM) return -1;
    e->stream->entries_added = entries_added;
    e->stream->max_del_ms = max_ms;
    e->stream->max_del_seq = max_seq;
    return 0;
}

void stream_entries_free(StreamEntry *entries, size_t n) {
    if (!entries) return;
    for (size_t i = 0; i < n; i++) stream_entry_free(&entries[i]);
    free(entries);
}
