import { eq, exists, isNotNull, sql } from 'drizzle-orm';
import type { SQL } from 'drizzle-orm';
import { datetime, int, MySqlDialect, mysqlTable, text } from 'drizzle-orm/mysql-core';
import { drizzle } from 'drizzle-orm/mysql-proxy';
import type { MySqlRemoteDatabase } from 'drizzle-orm/mysql-proxy';
import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import type { DataSchema, PaginationPayload, SelectQueryPayload, WhereNode } from 'zod-paginate';
import type {
  AnyDrizzleRelation,
  DrizzleBuildQueryContext,
  DrizzleSelectShape,
} from './drizzle-adapter';
import {
  applyDrizzlePaginationOnQuery,
  defineRelation,
  generatePaginationQuery,
  generateSelectQuery,
} from './drizzle-adapter';

// Statements are captured through Drizzle's mysql-proxy driver, so the
// assertions run on the SQL actually sent during `execute()`.

const users = mysqlTable('users', {
  id: int('id').notNull(),
  tenantId: int('tenant_id').notNull(),
  name: text('name'),
  deletedAt: datetime('deleted_at'),
});

const posts = mysqlTable('posts', {
  id: int('id').notNull(),
  authorId: int('author_id'),
  title: text('title'),
});

type StatementKind = 'main' | 'count' | 'relation';

function classify(query: string): StatementKind {
  if (query.startsWith('select count(')) return 'count';
  // Top-level FROM only: an `EXISTS (select … from posts)` stays a main query.
  if (/^select [^(]*from `posts`/.test(query)) return 'relation';
  return 'main';
}

interface RecordedStatement {
  kind: StatementKind;
  sql: string;
  params: unknown[];
}

/**
 * Fake driver: records every statement and answers with the positional rows
 * given for its kind (columns in select shape order).
 */
function createRecordingDb(rowsByKind: Partial<Record<StatementKind, unknown[][]>> = {}): {
  db: MySqlRemoteDatabase;
  statements: RecordedStatement[];
  sqlOf: (kind: StatementKind) => string | undefined;
} {
  const statements: RecordedStatement[] = [];
  const db = drizzle((query, params) => {
    const kind = classify(query);
    statements.push({ kind, sql: query, params });
    return Promise.resolve({ rows: rowsByKind[kind] ?? (kind === 'count' ? [[0]] : []) });
  });
  return {
    db,
    statements,
    sqlOf: (kind) => statements.find((statement) => statement.kind === kind)?.sql,
  };
}

function toParsed(
  parsed: Partial<PaginationPayload<DataSchema, 'LIMIT_OFFSET'>>,
): PaginationPayload<DataSchema, 'LIMIT_OFFSET'> {
  return { type: 'LIMIT_OFFSET', page: 1, limit: 10, ...parsed };
}

function eqFilter(field: string, value: string | number, not?: true): WhereNode {
  return {
    type: 'filter',
    field,
    condition: { group: field, op: '$eq', value, ...(not && { not }) },
  };
}

const dialect = new MySqlDialect();

function render(condition: SQL | undefined): string | undefined {
  return condition ? dialect.sqlToQuery(condition).sql : undefined;
}

function kindsOf(statements: RecordedStatement[]): StatementKind[] {
  return statements.map((statement) => statement.kind).sort();
}

function postsRelation(db: MySqlRemoteDatabase): AnyDrizzleRelation & { relationName: 'posts' } {
  return defineRelation({
    relationName: 'posts',
    fields: { id: posts.id, title: posts.title },
    foreignKey: posts.authorId,
    parentKey: users.id,
    buildQuery: (select) => db.select(select).from(posts),
  });
}

// ─── Relation scoping ─────────────────────────────────────────────────────────

describe('relation queries', () => {
  it('does not send relation queries when the page is empty', async () => {
    const { db, statements } = createRecordingDb({ main: [] });

    const result = await generatePaginationQuery(toParsed({ select: ['name', 'posts.title'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select) => db.select(select).from(users),
      relations: [postsRelation(db)],
    }).execute();

    expect(result.data).toEqual([]);
    expect(kindsOf(statements)).toEqual(['count', 'main']);
  });

  it('does not send relation queries when every parent key is null', async () => {
    const { db, statements } = createRecordingDb({ main: [['alice', null]] });

    const result = await generatePaginationQuery(toParsed({ select: ['name', 'posts.title'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select) => db.select(select).from(users),
      relations: [postsRelation(db)],
    }).execute();

    expect(result.data).toEqual([{ name: 'alice', posts: [] }]);
    expect(kindsOf(statements)).toEqual(['count', 'main']);
  });

  it('does not send relation queries of generateSelectQuery when no row is found', async () => {
    const { db, statements } = createRecordingDb({ main: [] });
    const parsed: SelectQueryPayload<DataSchema> = {
      fields: ['name', 'posts.title'],
      responseType: 'one',
    };

    const result = await generateSelectQuery(parsed, {
      fields: { name: users.name },
      buildQuery: (select) => db.select(select).from(users),
      relations: [postsRelation(db)],
    }).execute();

    expect(result).toBeNull();
    expect(kindsOf(statements)).toEqual(['main']);
  });

  it('skips a relation the client selects nothing from and leaves its key out', async () => {
    const { db, statements, sqlOf } = createRecordingDb({ main: [['alice']] });

    const query = generatePaginationQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select) => db.select(select).from(users),
      relations: [postsRelation(db)],
    });
    const result = await query.execute();

    expect(query.relationQueries).toHaveLength(0);
    expect(result.data).toEqual([{ name: 'alice' }]);
    expect(sqlOf('main')).not.toContain('__pk_posts');
    expect(kindsOf(statements)).toEqual(['count', 'main']);
  });

  it('skips an unselected relation in generateSelectQuery', async () => {
    const { db, statements } = createRecordingDb({ main: [['alice']] });

    const result = await generateSelectQuery(
      { fields: ['name'], responseType: 'many' },
      {
        fields: { name: users.name },
        buildQuery: (select) => db.select(select).from(users),
        relations: [postsRelation(db)],
      },
    ).execute();

    expect(result.data).toEqual([{ name: 'alice' }]);
    expect(kindsOf(statements)).toEqual(['main']);
  });

  it('runs a relation with extraSelect even when none of its fields is selected', async () => {
    const { db, sqlOf } = createRecordingDb({
      main: [['alice', 1]],
      relation: [[10, 'Hello', 1]],
    });

    const result = await generatePaginationQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select) => db.select(select).from(users),
      relations: [
        defineRelation({
          relationName: 'posts',
          fields: { title: posts.title },
          extraSelect: { postId: posts.id, postTitle: posts.title },
          foreignKey: posts.authorId,
          parentKey: users.id,
          buildQuery: (select) => db.select(select).from(posts),
        }),
      ],
    }).execute();

    expect(sqlOf('relation')).toBe(
      'select `id`, `title`, `author_id` from `posts` where `posts`.`author_id` in (?)',
    );
    expect(result.data).toEqual([{ name: 'alice', posts: [{ postId: 10, postTitle: 'Hello' }] }]);
    expectTypeOf(result.data[0]?.posts?.[0]?.postId).toEqualTypeOf<number | undefined>();
  });
});

// ─── buildQuery context, count and base order ────────────────────────────────

describe('buildQuery context', () => {
  it('tells the main, count and relation queries apart', async () => {
    const { db } = createRecordingDb({ main: [['alice', 1]] });
    const contexts: DrizzleBuildQueryContext[] = [];
    const relationContexts: DrizzleBuildQueryContext[] = [];

    await generatePaginationQuery(toParsed({ select: ['name', 'posts.title'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select, context) => {
        contexts.push(context);
        return db.select(select).from(users);
      },
      relations: [
        defineRelation({
          relationName: 'posts',
          fields: { title: posts.title },
          foreignKey: posts.authorId,
          parentKey: users.id,
          buildQuery: (select, context) => {
            relationContexts.push(context);
            return db.select(select).from(posts);
          },
        }),
      ],
    }).execute();

    expect(contexts).toEqual([{ kind: 'main' }, { kind: 'count' }]);
    expect(relationContexts.length).toBeGreaterThan(0);
    expect(relationContexts.every((context) => context.kind === 'relation')).toBe(true);
  });

  it('lets buildQuery leave out GROUP BY on the count query', async () => {
    const { db, sqlOf } = createRecordingDb();

    await generatePaginationQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select, { kind }) => {
        const query = db.select(select).from(users).$dynamic();
        return kind === 'count' ? query : query.groupBy(users.id);
      },
    }).execute();

    expect(sqlOf('main')).toContain('group by `users`.`id`');
    expect(sqlOf('count')).not.toContain('group by');
  });

  it('passes { kind: "main" } from applyDrizzlePaginationOnQuery and generateSelectQuery', () => {
    const { db } = createRecordingDb();
    const buildQuery = vi.fn((select: DrizzleSelectShape<typeof users.name>) =>
      db.select(select).from(users),
    );

    applyDrizzlePaginationOnQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery,
    });
    generateSelectQuery(
      { fields: ['name'], responseType: 'many' },
      { fields: { name: users.name }, buildQuery },
    );

    expect(buildQuery.mock.calls.map((call: unknown[]) => call[1])).toEqual([
      { kind: 'main' },
      { kind: 'main' },
    ]);
  });
});

describe('count option', () => {
  it('counts distinct values with count.distinct', async () => {
    const { db, sqlOf } = createRecordingDb({ count: [[3]] });

    const result = await generatePaginationQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      count: { distinct: users.id },
      buildQuery: (select) => db.select(select).from(users),
    }).execute();

    expect(sqlOf('count')).toBe('select count(distinct `id`) from `users`');
    expect(result.pagination.totalItems).toBe(3);
  });

  it('qualifies the distinct column when buildQuery joins tables', async () => {
    const { db, sqlOf } = createRecordingDb();

    await generatePaginationQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      count: { distinct: users.id },
      buildQuery: (select) =>
        db.select(select).from(users).leftJoin(posts, eq(posts.authorId, users.id)),
    }).execute();

    expect(sqlOf('count')).toBe(
      'select count(distinct `users`.`id`) from `users` left join `posts` on `posts`.`author_id` = `users`.`id`',
    );
  });

  it('keeps count(*) by default', async () => {
    const { db, sqlOf } = createRecordingDb();

    await generatePaginationQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select) => db.select(select).from(users),
    }).execute();

    expect(sqlOf('count')).toBe('select count(*) from `users`');
  });
});

describe('orderBy option', () => {
  it('appends the base order after the client sort on the main query only', async () => {
    const { db, sqlOf } = createRecordingDb();

    await generatePaginationQuery(
      toParsed({ select: ['name'], sortBy: [{ property: 'name', direction: 'DESC' }] }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        orderBy: [sql`${users.id} asc`],
        buildQuery: (select) => db.select(select).from(users),
      },
    ).execute();

    expect(sqlOf('main')).toContain('order by `users`.`name` desc, `users`.`id` asc');
    expect(sqlOf('count')).not.toContain('order by');
  });

  it('applies the base order alone when the client sends no sort', async () => {
    const { db, sqlOf } = createRecordingDb();

    await applyDrizzlePaginationOnQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      orderBy: [sql`${users.id} asc`],
      buildQuery: (select) => db.select(select).from(users),
    }).query;

    expect(sqlOf('main')).toContain('order by `users`.`id` asc');
  });

  it('applies orderBy in generateSelectQuery', async () => {
    const { db, sqlOf } = createRecordingDb();

    await generateSelectQuery(
      { fields: ['name'], responseType: 'many' },
      {
        fields: { name: users.name },
        orderBy: [sql`${users.id} desc`],
        buildQuery: (select) => db.select(select).from(users),
      },
    ).execute();

    expect(sqlOf('main')).toContain('order by `users`.`id` desc');
  });
});

// ─── extraSelect and finalWhere ──────────────────────────────────────────────

describe('extraSelect option', () => {
  it('always selects the extra columns and keeps them in the rows', async () => {
    const { db, sqlOf } = createRecordingDb({ main: [['alice', 1, 7]] });

    const result = await generatePaginationQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name, id: users.id },
      extraSelect: { id: users.id, tenantId: users.tenantId },
      buildQuery: (select) => db.select(select).from(users),
    }).execute();

    expect(sqlOf('main')).toBe('select `name`, `id`, `tenant_id` from `users` limit ?');
    expect(result.data).toEqual([{ name: 'alice', id: 1, tenantId: 7 }]);
    expectTypeOf(result.data[0]?.tenantId).toEqualTypeOf<number | undefined>();
  });

  it('accepts a key also selected by the client when it maps to the same column', () => {
    const { db } = createRecordingDb();

    const query = generatePaginationQuery(toParsed({ select: ['id', 'name'] }), {
      dialect: 'mysql',
      fields: { name: users.name, id: users.id },
      extraSelect: { id: users.id },
      buildQuery: (select) => db.select(select).from(users),
    });

    expect(Object.keys(query.clauses.select)).toEqual(['id', 'name']);
  });

  it('throws when a key is selected by the client with another column', () => {
    const { db } = createRecordingDb();

    expect(() =>
      generatePaginationQuery(toParsed({ select: ['name'] }), {
        dialect: 'mysql',
        fields: { name: users.name },
        extraSelect: { name: posts.title },
        buildQuery: (select) => db.select(select).from(users),
      }),
    ).toThrow('extraSelect key "name" of the main query');
  });

  it('adds the extra columns in generateSelectQuery', async () => {
    const { db } = createRecordingDb({ main: [['alice', 1]] });

    const result = await generateSelectQuery(
      { fields: ['name'], responseType: 'one' },
      {
        fields: { name: users.name },
        extraSelect: { id: users.id },
        buildQuery: (select) => db.select(select).from(users),
      },
    ).execute();

    expect(result).toEqual({ data: { name: 'alice', id: 1 } });
  });
});

describe('finalWhere', () => {
  it('combines the base where with the client filters', () => {
    const { db } = createRecordingDb();

    const query = generatePaginationQuery(
      toParsed({ select: ['name'], filters: eqFilter('name', 'alice') }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        where: eq(users.tenantId, 7),
        buildQuery: (select) => db.select(select).from(users),
      },
    );

    expect(render(query.finalWhere)).toBe('(`users`.`tenant_id` = ? and `users`.`name` = ?)');
    expect(render(query.clauses.where)).toBe('`users`.`name` = ?');
  });

  it('is undefined when no condition applies', () => {
    const { db } = createRecordingDb();

    const { finalWhere } = applyDrizzlePaginationOnQuery(toParsed({ select: ['name'] }), {
      dialect: 'mysql',
      fields: { name: users.name },
      buildQuery: (select) => db.select(select).from(users),
    });

    expect(finalWhere).toBeUndefined();
  });
});

// ─── filterFields ────────────────────────────────────────────────────────────

describe('filterFields option', () => {
  it('converts a filter-only column with the regular operators without selecting it', () => {
    const { db } = createRecordingDb();

    const query = generatePaginationQuery(
      toParsed({ select: ['name'], filters: eqFilter('tenant', 7) }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        filterFields: { tenant: users.tenantId },
        buildQuery: (select) => db.select(select).from(users),
      },
    );

    expect(render(query.clauses.where)).toBe('`users`.`tenant_id` = ?');
    expect(Object.keys(query.clauses.select)).toEqual(['name']);
  });

  it('builds a virtual filter with a resolver and applies `not` itself', () => {
    const { db } = createRecordingDb();
    const isDeleted = vi.fn((condition: { op: string; value?: unknown }) =>
      condition.op === '$eq' && condition.value === 1 ? isNotNull(users.deletedAt) : undefined,
    );

    const query = generatePaginationQuery(
      toParsed({ select: ['name'], filters: eqFilter('isDeleted', 1, true) }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        filterFields: { isDeleted },
        buildQuery: (select) => db.select(select).from(users),
      },
    );

    expect(isDeleted).toHaveBeenCalledWith(
      { group: 'isDeleted', op: '$eq', value: 1, not: true },
      expect.objectContaining({ operators: expect.any(Object) }),
    );
    expect(render(query.clauses.where)).toBe('not `users`.`deleted_at` is not null');
  });

  it('drops the filter when the resolver returns undefined', () => {
    const { db } = createRecordingDb();

    const query = generatePaginationQuery(
      toParsed({
        select: ['name'],
        filters: { type: 'and', items: [eqFilter('isDeleted', 0), eqFilter('name', 'bob')] },
      }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        filterFields: { isDeleted: () => undefined },
        buildQuery: (select) => db.select(select).from(users),
      },
    );

    expect(render(query.clauses.where)).toBe('`users`.`name` = ?');
  });

  it('takes precedence over fields', () => {
    const { db } = createRecordingDb();

    const query = generatePaginationQuery(
      toParsed({ select: ['name'], filters: eqFilter('name', 'alice') }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        filterFields: {
          name: (condition) =>
            condition.op === '$eq'
              ? sql`lower(${users.name}) = lower(${condition.value})`
              : undefined,
        },
        buildQuery: (select) => db.select(select).from(users),
      },
    );

    expect(render(query.clauses.where)).toBe('lower(`users`.`name`) = lower(?)');
  });

  it('applies a relation-prefixed filter-only field to the main query, not the relation', async () => {
    const { db, sqlOf } = createRecordingDb({ main: [['alice', 1]] });
    const hasPosts = exists(
      db
        .select({ one: sql`1` })
        .from(posts)
        .where(eq(posts.authorId, users.id)),
    );

    await generatePaginationQuery(
      toParsed({
        select: ['name', 'posts.title'],
        filters: {
          type: 'and',
          items: [eqFilter('posts.hasAny', 1), eqFilter('posts.title', 'Hello')],
        },
      }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        filterFields: { 'posts.hasAny': () => hasPosts },
        buildQuery: (select) => db.select(select).from(users),
        relations: [postsRelation(db)],
      },
    ).execute();

    expect(sqlOf('main')).toContain('where exists (select 1 from `posts`');
    expect(sqlOf('relation')).toBe(
      'select `title`, `author_id` from `posts` where (`posts`.`title` = ? and `posts`.`author_id` in (?))',
    );
  });

  it('is supported by applyDrizzlePaginationOnQuery', () => {
    const { db } = createRecordingDb();

    const { clauses } = applyDrizzlePaginationOnQuery(
      toParsed({ select: ['name'], filters: eqFilter('tenant', 3) }),
      {
        dialect: 'mysql',
        fields: { name: users.name },
        filterFields: { tenant: users.tenantId },
        buildQuery: (select) => db.select(select).from(users),
      },
    );

    expect(render(clauses.where)).toBe('`users`.`tenant_id` = ?');
  });
});
