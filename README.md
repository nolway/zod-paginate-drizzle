# zod-paginate-drizzle

Drizzle adapter for [`zod-paginate`](https://github.com/nolway/zod-paginate).

This library is **not standalone** — it requires [`zod-paginate`](https://github.com/nolway/zod-paginate) as a base. `zod-paginate` handles schema definition, query parsing, and validation; this package provides the Drizzle ORM integration to turn those parsed params into actual SQL clauses (`select`, `where`, `orderBy`, `limit`, `offset`).

## Features

- Works with parsed `PaginationPayload` from `zod-paginate`
- Supports PostgreSQL and MySQL dialect defaults
- Converts filter trees (`and` / `or`) into Drizzle expressions
- Handles field mapping with strict or permissive mode
- Supports generated `select` aliases with collision handling
- Includes reusable operator sets for PG and MySQL
- **Relations**: fetch related data (one-to-many) as separate queries and assemble them into parent rows
- **Base conditions**: declare `where` conditions (soft-delete, tenant scoping…) that are always ANDed with client filters, cursor, count and relation scoping
- **Type-safe pagination metadata**: return type is narrowed to `LimitOffsetPaginationResponseMeta` or `CursorPaginationResponseMeta` based on the parsed pagination type

## Installation

```bash
npm install zod-paginate-drizzle
```

You will also need:

- `drizzle-orm`
- `zod-paginate`
- `zod`

## Quick start

### Paginated query with `generatePaginationQuery`

```ts
import { generatePaginationQuery, defineRelation } from 'zod-paginate-drizzle';

// `parsed` is the validated output from zod-paginate (PaginationPayload)
const parsed = {
  type: 'LIMIT_OFFSET',
  page: 1,
  limit: 20,
  select: ['id', 'name', 'posts.id', 'posts.title'],
  sortBy: [{ property: 'id', direction: 'ASC' }],
  filters: {
    type: 'filter',
    field: 'status',
    condition: { group: 'status', op: '$eq', value: 'ACTIVE' },
  },
};

const query = generatePaginationQuery(parsed, {
  dialect: 'pg',
  buildQuery: (select) => db.select(select).from(users),
  fields: { id: users.id, name: users.name, status: users.status },
  relations: [
    defineRelation({
      relationName: 'posts',
      fields: { id: posts.id, title: posts.title },
      foreignKey: posts.authorId,
      parentKey: users.id,
      buildQuery: (select) => db.select(select).from(posts),
    }),
  ],
});

// execute() runs the main query + all relation queries, assembles the result,
// and computes pagination metadata automatically
const { data, pagination } = await query.execute();

// data[0].posts is an array of { id, title }
// pagination is typed as LimitOffsetPaginationResponseMeta
// (narrowed from the 'LIMIT_OFFSET' type passed in parsed)
```

### Select-only query with `generateSelectQuery`

When you only need to select fields (no filters, sorting, or pagination), use `generateSelectQuery` with `SelectQueryPayload` from `zod-paginate`:

```ts
import { generateSelectQuery, defineRelation } from 'zod-paginate-drizzle';

const parsed = {
  fields: ['id', 'name', 'posts.title'],
  responseType: 'many',
};

const query = generateSelectQuery(parsed, {
  buildQuery: (select) => db.select(select).from(users),
  fields: { id: users.id, name: users.name },
  relations: [
    defineRelation({
      relationName: 'posts',
      fields: { title: posts.title },
      foreignKey: posts.authorId,
      parentKey: users.id,
      buildQuery: (select) => db.select(select).from(posts),
    }),
  ],
});

const { data } = await query.execute();
// data[0].posts is an array of { title }
```

#### Single-object response with `responseType: 'one'`

When `zod-paginate`'s `select()` is configured with `responseType: 'one'`, the parsed params include `responseType: 'one'`. `generateSelectQuery` automatically applies `LIMIT 1` and returns a single object (or `null`) instead of an array:

```ts
const parsed = {
  fields: ['id', 'name', 'email'],
  responseType: 'one',  // ← from zod-paginate's select({ responseType: 'one' })
};

const query = generateSelectQuery(parsed, {
  buildQuery: (select) => db.select(select).from(users),
  fields: { id: users.id, name: users.name, email: users.email },
});

const result = await query.execute();
// result = { data: { id: 1, name: 'Alice', email: 'alice@test.com' } }
// or result = null if no row is found
```

When `responseType` is `'many'` (the default) or omitted, `execute()` returns `{ data: T[] }` as before.

### Without relations

`relations` is optional — simply omit it:

```ts
const query = generatePaginationQuery(parsed, {
  dialect: 'pg',
  buildQuery: (select) => db.select(select).from(users),
  fields: { id: users.id, name: users.name, email: users.email },
});

const { data, pagination } = await query.execute();
```

### Manual execution

If you need more control, you can use the lower-level properties instead of `execute()`:

```ts
const query = generatePaginationQuery(parsed, config);

// Execute queries yourself
const [mainRows, ...relationRows] = await Promise.all([
  query.query,
  ...query.relationQueries.map((r) => r.query),
]);

// Assemble relations manually
const data = query.assemble(mainRows, relationRows);

// Access raw clauses
query.clauses.where;   // SQL | undefined (client filters / cursor only, without the base `where`)
query.clauses.orderBy; // SQL[]
query.clauses.limit;   // number | undefined
query.clauses.offset;  // number | undefined
```

## Base conditions (`where`)

> [!WARNING]
> **Never call `.where()` inside `buildQuery`.** The library calls `.where()` on the query returned by `buildQuery` (client filters, cursor, count query, relation scoping…) and Drizzle's `.where()` **replaces** the previous WHERE instead of combining with it, so such a condition would be silently dropped. Since 7.0.0 the library **throws an error** when `buildQuery` returns a query that already has a WHERE clause. Use the `where` option instead.

Use `where` to declare conditions that must **always** apply (visibility, soft-delete, tenant scoping…). It is available on the main config of `generatePaginationQuery`, `generateSelectQuery` and `applyDrizzlePaginationOnQuery`, and on every relation passed to `defineRelation()`.

The library ANDs it with its own conditions everywhere it builds a WHERE:

| Query | Final WHERE |
|---|---|
| Main query | `where AND client filters AND cursor condition` |
| Count query (`LIMIT_OFFSET`) | same as the main query, so `totalItems` stays correct |
| Relation query | `relation.where AND relation client filters (e.g. posts.title) AND foreignKey IN (parent ids)` |

When a side is missing, the other one is used as is; when nothing applies, `.where()` is not called.

Example: only list active users of the current tenant, with their non-deleted posts.

```ts
import { and, eq, isNull } from 'drizzle-orm';

const { data, pagination } = await generatePaginationQuery(parsed, {
  dialect: 'pg',
  fields: { id: users.id, name: users.name },
  buildQuery: (select) => db.select(select).from(users), // no .where() here
  where: and(eq(users.tenantId, tenantId), isNull(users.deletedAt)),
  relations: [
    defineRelation({
      relationName: 'posts',
      fields: { id: posts.id, title: posts.title },
      foreignKey: posts.authorId,
      parentKey: users.id,
      buildQuery: (select) => db.select(select).from(posts), // no .where() here
      where: isNull(posts.deletedAt),
    }),
  ],
}).execute();
```

SQL sent (with `select: ['id', 'name', 'posts.id', 'posts.title']` and a page containing two users):

```sql
-- main query
select "id", "name", "id" from "users"
where ("users"."tenant_id" = $1 and "users"."deleted_at" is null) limit $2

-- count query
select count(*) from "users"
where ("users"."tenant_id" = $1 and "users"."deleted_at" is null)

-- posts relation
select "id", "title", "author_id" from "posts"
where ("posts"."deleted_at" is null and "posts"."author_id" in ($1, $2))
```

`clauses.where` (returned by `generatePaginationQuery` / `applyDrizzlePaginationOnQuery`) only contains the condition derived from the parsed pagination; the base `where` is applied on the returned `query`, the count query and the relation queries.

### Migrating from 6.x

In 6.x a `.where()` inside `buildQuery` was silently dropped (always for relations, and for the main/count query as soon as a client filter or a cursor was applied). In 7.0.0 it throws:

```
[zod-paginate-drizzle] buildQuery of the relation "posts" returned a query that already has a WHERE clause. [...]
```

Move the condition from `buildQuery` to `where`, on the main config or on the relation:

```diff
 defineRelation({
   relationName: 'posts',
   // ...
-  buildQuery: (select) => db.select(select).from(posts).where(isNull(posts.deletedAt)),
+  buildQuery: (select) => db.select(select).from(posts),
+  where: isNull(posts.deletedAt),
 })
```

This applies to every `buildQuery`: `generatePaginationQuery`, `generateSelectQuery`, `applyDrizzlePaginationOnQuery` and relations. `.where(undefined)` (optional condition not set) is accepted. Detection relies on Drizzle's select builder metadata (pg / mysql / sqlite); joins and other builder methods in `buildQuery` are unaffected.

## Working with joins

The `buildQuery` callback receives the generated select shape, so you build
your query (including joins) naturally:

```ts
const fields = {
  userName: users.name,
  postTitle: posts.title,
};

const query = generatePaginationQuery(parsed, {
  dialect: 'pg',
  fields,
  buildQuery: (select) =>
    db
      .select(select)
      .from(users)
      .leftJoin(posts, eq(users.id, posts.authorId)),
  relations: [],
});

const { data } = await query.execute();
```

## API

### `generatePaginationQuery(parsed, config)`

Main entry point. Builds a paginated query with optional relations. Returns a `DrizzlePaginationResult` object.

The return type is **narrowed based on the pagination type** in `parsed`:

```ts
// When parsed has type: 'LIMIT_OFFSET'
const query = generatePaginationQuery(parsed, config);
const { pagination } = await query.execute();
// pagination: LimitOffsetPaginationResponseMeta
//   → { totalItems, totalPages, currentPage, itemsPerPage }

// When parsed has type: 'CURSOR'
const query = generatePaginationQuery(parsed, config);
const { pagination } = await query.execute();
// pagination: CursorPaginationResponseMeta
//   → { itemsPerPage, cursor, sortBy, filter }
```

**Config** (`GeneratePaginationQueryConfig`):

| Option | Type | Description |
|---|---|---|
| `dialect` | `'pg' \| 'mysql'` | Database dialect |
| `buildQuery` | `(selectShape) => query` | Receives the generated select shape, returns a Drizzle query builder. Must not call `.where()` (throws), use `where` |
| `fields` | `Record<string, Column>` | Map from allowed field paths to Drizzle columns |
| `where` | `SQL` (optional) | Base condition ANDed with client filters / cursor on the main and count queries (see [Base conditions](#base-conditions-where)) |
| `relations` | `DrizzleRelation[]` (optional) | Array of relations created with `defineRelation()` |
| `strictFieldMapping` | `boolean` (default `true`) | Throw when a requested field has no mapping |
| `selectAlias` | `(fieldPath: string) => string` | Custom alias generator (default: `a.b` → `a_b`) |
| `operators` | `DrizzleSqlOperatorSet` | Custom operator set (optional) |

**Returns** (`DrizzlePaginationResult`):

| Property | Type | Description |
|---|---|---|
| `query` | `DrizzleDynamicQuery` | The main Drizzle query (awaitable) with all clauses applied |
| `clauses` | `DrizzlePaginationClauses` | Generated clauses (`select`, `where`, `orderBy`, `limit`, `offset`) |
| `relationQueries` | `DrizzleRelationQuery[]` | Prepared relation queries (for manual execution) |
| `assemble` | `(mainRows, relationResults) => rows` | Manual row assembler |
| `execute` | `() => Promise<{ data, pagination }>` | Runs everything and returns assembled data + pagination metadata |

### `generateSelectQuery(parsed, config)`

Select-only counterpart of `generatePaginationQuery`. Works with `SelectQueryPayload` from `zod-paginate` (only `fields` and `responseType` — no filters, sorting, or pagination).

When `parsed.responseType` is `'one'`, the query is automatically limited to 1 row and `execute()` returns `SelectResponse<TSchema, ..., 'one'> | null` (`null` when no row is found). Otherwise it returns `SelectResponse<TSchema, ..., 'many'>` (array).

**Config**:

| Option | Type | Description |
|---|---|---|
| `buildQuery` | `(selectShape) => query` | Receives the generated select shape, returns a Drizzle query builder. Must not call `.where()` (throws), use `where` |
| `fields` | `Record<string, Column>` | Map from allowed field paths to Drizzle columns |
| `where` | `SQL` (optional) | Base condition applied to the main query (see [Base conditions](#base-conditions-where)) |
| `relations` | `DrizzleRelation[]` (optional) | Array of relations created with `defineRelation()` |
| `strictFieldMapping` | `boolean` (default `true`) | Throw when a requested field has no mapping |
| `selectAlias` | `(fieldPath: string) => string` | Custom alias generator (default: `a.b` → `a_b`) |

**Returns** (`DrizzleSelectWithRelationsResult`):

| Property | Type | Description |
|---|---|---|
| `query` | `DrizzleDynamicQuery` | The main Drizzle query (awaitable) |
| `relationQueries` | `DrizzleRelationQuery[]` | Prepared relation queries |
| `assemble` | `(mainRows, relationResults) => rows` | Manual row assembler |
| `execute` | `() => Promise<SelectResponse<TSchema> \| null>` | Runs everything and returns `{ data }`. When `responseType` is `'one'`: returns `{ data }` with a single object, or `null` if no row is found. Otherwise: `data` is an array. |

### `defineRelation(config)`

Type-safe factory for creating relation definitions. Each relation describes a one-to-many (or one-to-one) relationship fetched as a separate query and assembled into parent rows.

```ts
const postsRelation = defineRelation({
  relationName: 'posts',        // key in the assembled result
  fields: {                     // column map for the child table
    id: posts.id,
    title: posts.title,
  },
  foreignKey: posts.authorId,   // child FK column(s)
  parentKey: users.id,          // parent PK column(s)
  where: isNull(posts.deletedAt), // optional base condition (.where() in buildQuery throws)
  buildQuery: (select) =>       // factory for child query
    db.select(select).from(posts),
});
```

The optional `where` is ANDed with the relation-prefixed client filters (e.g. `posts.title`) and with the parent scope (`foreignKey IN (…)`) added by `execute()`. See [Base conditions](#base-conditions-where).

#### One-to-one relations (`mode: 'one'`)

By default, relations are assembled as arrays (`mode: 'many'`). For one-to-one relations, set `mode: 'one'` to get a single object or `null` instead:

```ts
const profileRelation = defineRelation({
  relationName: 'profile',
  fields: { bio: profiles.bio, avatar: profiles.avatar },
  foreignKey: profiles.userId,
  parentKey: users.id,
  mode: 'one',                  // ← single object | null
  buildQuery: (select) => db.select(select).from(profiles),
});

const { data } = await query.execute();
// data[0].profile is { bio, avatar } | null  (not an array)
```

The return type is narrowed at the type level: `mode: 'one'` produces `T | null`, `mode: 'many'` (default) produces `T[]`.

#### Per-relation `orderBy` and `limit`

You can set a static `orderBy` and a per-parent `limit` directly on the relation definition. This is useful for "last N items" patterns:

```ts
import { desc } from 'drizzle-orm';

const recentPostsRelation = defineRelation({
  relationName: 'posts',
  fields: { id: posts.id, title: posts.title, createdAt: posts.createdAt },
  foreignKey: posts.authorId,
  parentKey: users.id,
  orderBy: [desc(posts.createdAt)],  // static sort (tiebreaker if client also sorts)
  limit: 5,                          // keep the 5 most recent posts per user
  buildQuery: (select) => db.select(select).from(posts),
});

const { data } = await query.execute();
// data[0].posts has at most 5 items, ordered by createdAt DESC
```

- `orderBy` is applied at the SQL level. If the client also requests sorting for this relation via query params (e.g. `sortBy=posts.title`), the client sort takes priority and the static order acts as a tiebreaker.
- `limit` is applied **per parent** during assembly (not at the SQL level). All matching children are fetched from the database; the limit caps how many are kept for each parent row.
- `limit` is ignored when `mode` is `'one'` (already capped at 1).

Composite foreign keys are supported using arrays:

```ts
defineRelation({
  relationName: 'items',
  fields: { id: items.id },
  foreignKey: [items.orderId, items.tenantId],
  parentKey: [orders.id, orders.tenantId],
  buildQuery: (select) => db.select(select).from(items),
});
```

### `buildLimitOffsetResponseMeta(parsed, totalItems)`

Computes limit/offset pagination metadata from parsed params and total count.

Returns `LimitOffsetPaginationResponseMeta`:

```ts
{ totalItems, totalPages, currentPage, itemsPerPage, sortBy, filter }
```

### `buildCursorResponseMeta(parsed, rows, cursorField?, selectAlias?)`

Computes cursor pagination metadata from parsed params and result rows.

Returns `CursorPaginationResponseMeta`:

```ts
{ itemsPerPage, cursor, sortBy, filter }
```

### `createPgDrizzleOperators()`

Returns default PostgreSQL operators for Drizzle.

Includes support for `$contains` through Drizzle `arrayContains`.

### `createMySqlDrizzleOperators()`

Returns default MySQL operators for Drizzle.

`$ilike` and `$sw` map to `like` (collation decides case sensitivity).

`$contains` maps to a substring match via `like` (the column must contain every provided value), since MySQL has no PostgreSQL-style array containment operator (`@>`).

## Supported filter operators

| Operator | Description |
|---|---|
| `$null` | Is null / is not null |
| `$eq` | Equals |
| `$in` | In array |
| `$contains` | PG: array contains (`@>`, via `arrayContains`). MySQL: substring match (`like '%value%'`, all values required) |
| `$gt` | Greater than |
| `$gte` | Greater than or equal |
| `$lt` | Less than |
| `$lte` | Less than or equal |
| `$btw` | Between (inclusive) |
| `$ilike` | Case-insensitive like |
| `$sw` | Starts with |

All operators support the `not` modifier for negation.

## Important notes

### Empty select shape

When the parsed pagination has no `select`, the adapter passes `{}` to `buildQuery`. Calling `db.select({})` generates invalid SQL. Handle this in your callback:

```ts
buildQuery: (select) => {
  if (Object.keys(select).length > 0) {
    return db.select(select).from(users);
  }
  return db.select().from(users);
},
```
