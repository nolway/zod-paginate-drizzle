import { and, eq, isNull } from 'drizzle-orm';
import { datetime, int, mysqlTable, text } from 'drizzle-orm/mysql-core';
import { drizzle } from 'drizzle-orm/mysql-proxy';
import type { MySqlRemoteDatabase } from 'drizzle-orm/mysql-proxy';
import { integer, pgTable } from 'drizzle-orm/pg-core';
import { drizzle as drizzlePg } from 'drizzle-orm/pg-proxy';
import { describe, expect, it } from 'vitest';
import type { DataSchema, PaginationPayload } from 'zod-paginate';
import {
  applyDrizzlePaginationOnQuery,
  defineRelation,
  generatePaginationQuery,
  generateSelectQuery,
} from './drizzle-adapter';

// These tests capture the real SQL sent to the driver (through Drizzle's
// mysql-proxy driver) during `execute()`, because relation scoping is only
// applied at execution time.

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
  deletedAt: datetime('deleted_at'),
});

const activeUsers = and(eq(users.tenantId, 7), isNull(users.deletedAt));
const activePosts = isNull(posts.deletedAt);

const ACTIVE_USERS_SQL = '(`users`.`tenant_id` = ? and `users`.`deleted_at` is null)';
const ACTIVE_POSTS_SQL = '`posts`.`deleted_at` is null';

interface RecordedStatement {
  sql: string;
  params: unknown[];
}

type StatementKind = 'main' | 'count' | 'relation';

function classify(query: string): StatementKind {
  if (query.startsWith('select count(*)')) return 'count';
  if (query.includes('from `posts`')) return 'relation';
  return 'main';
}

/**
 * Fake driver: records every statement and returns positional rows matching
 * the select shapes used below (main: `id, __pk_posts`; relation:
 * `id, __fk`; count: `count`).
 */
function createRecordingDb(): {
  db: MySqlRemoteDatabase;
  statement: (kind: StatementKind) => RecordedStatement;
  statements: RecordedStatement[];
} {
  const statements: RecordedStatement[] = [];
  const rowsByKind: Record<StatementKind, unknown[][]> = {
    main: [
      [1, 1],
      [2, 2],
    ],
    count: [[2]],
    relation: [
      [10, 1],
      [11, 2],
    ],
  };

  const db = drizzle((query, params) => {
    statements.push({ sql: query, params });
    return Promise.resolve({ rows: rowsByKind[classify(query)] });
  });

  const statement = (kind: StatementKind): RecordedStatement => {
    const matching = statements.filter((s) => classify(s.sql) === kind);
    expect(matching).toHaveLength(1);
    const [first] = matching;
    if (!first) throw new Error(`No ${kind} statement recorded`);
    return first;
  };

  return { db, statement, statements };
}

function toParsed(pagination: PaginationPayload<DataSchema>): PaginationPayload<DataSchema> {
  return pagination;
}

const eqFilter = (field: string, value: string): PaginationPayload<DataSchema>['filters'] => ({
  type: 'filter',
  field,
  condition: { group: field, op: '$eq', value },
});

describe('base `where` option', () => {
  describe('generatePaginationQuery — main and count queries', () => {
    it('applies the base condition on the main query without client filters', async () => {
      const { db, statement } = createRecordingDb();

      const result = generatePaginationQuery(
        toParsed({ type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] }),
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
        },
      );
      await result.execute();

      expect(statement('main')).toEqual({
        sql: `select \`id\` from \`users\` where ${ACTIVE_USERS_SQL} limit ?`,
        params: [7, 10],
      });
      // `clauses.where` only reflects the client-derived pagination condition.
      expect(result.clauses.where).toBeUndefined();
    });

    it('ANDs the base condition with client filters on the main query', async () => {
      const { db, statement } = createRecordingDb();

      await generatePaginationQuery(
        toParsed({
          type: 'LIMIT_OFFSET',
          limit: 10,
          page: 2,
          select: ['id'],
          filters: eqFilter('name', 'foo'),
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id, name: users.name },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: `select \`id\` from \`users\` where (${ACTIVE_USERS_SQL} and \`users\`.\`name\` = ?) limit ? offset ?`,
        params: [7, 'foo', 10, 10],
      });
    });

    it('applies the base condition on the count query without client filters', async () => {
      const { db, statement } = createRecordingDb();

      const { pagination } = await generatePaginationQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] },
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
        },
      ).execute();

      expect(statement('count')).toEqual({
        sql: `select count(*) from \`users\` where ${ACTIVE_USERS_SQL}`,
        params: [7],
      });
      expect(pagination.totalItems).toBe(2);
    });

    it('applies the base condition on the count query with client filters', async () => {
      const { db, statement } = createRecordingDb();

      await generatePaginationQuery(
        toParsed({
          type: 'LIMIT_OFFSET',
          limit: 10,
          page: 1,
          select: ['id'],
          filters: eqFilter('name', 'foo'),
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id, name: users.name },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
        },
      ).execute();

      expect(statement('count')).toEqual({
        sql: `select count(*) from \`users\` where (${ACTIVE_USERS_SQL} and \`users\`.\`name\` = ?)`,
        params: [7, 'foo'],
      });
    });

    it('keeps the base condition alongside the cursor condition (CURSOR)', async () => {
      const { db, statement, statements } = createRecordingDb();

      await generatePaginationQuery(
        toParsed({
          type: 'CURSOR',
          limit: 10,
          cursor: 5,
          cursorProperty: 'id',
          select: ['id'],
          sortBy: [{ property: 'id', direction: 'ASC' }],
          filters: eqFilter('name', 'foo'),
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id, name: users.name },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: `select \`id\` from \`users\` where (${ACTIVE_USERS_SQL} and (\`users\`.\`name\` = ? and \`users\`.\`id\` > ?)) order by \`users\`.\`id\` asc limit ?`,
        params: [7, 'foo', 5, 10],
      });
      // No count query in cursor mode.
      expect(statements).toHaveLength(1);
    });
  });

  describe('generatePaginationQuery — relations', () => {
    const postsRelation = (db: MySqlRemoteDatabase): ReturnType<typeof defineRelation> =>
      defineRelation({
        relationName: 'posts',
        fields: { id: posts.id, title: posts.title },
        foreignKey: posts.authorId,
        parentKey: users.id,
        buildQuery: (select) => db.select(select).from(posts),
        where: activePosts,
      });

    it('keeps the relation base condition next to the parent scope', async () => {
      const { db, statement } = createRecordingDb();

      const { data } = await generatePaginationQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id', 'posts.id'] },
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
          relations: [postsRelation(db)],
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: `select \`id\`, \`id\` from \`users\` where ${ACTIVE_USERS_SQL} limit ?`,
        params: [7, 10],
      });
      expect(statement('relation')).toEqual({
        sql: `select \`id\`, \`author_id\` from \`posts\` where (${ACTIVE_POSTS_SQL} and \`posts\`.\`author_id\` in (?, ?))`,
        params: [1, 2],
      });
      expect(data).toEqual([
        { id: 1, posts: [{ id: 10 }] },
        { id: 2, posts: [{ id: 11 }] },
      ]);
    });

    it('ANDs the relation base condition, relation client filters and parent scope', async () => {
      const { db, statement } = createRecordingDb();

      await generatePaginationQuery(
        toParsed({
          type: 'LIMIT_OFFSET',
          limit: 10,
          page: 1,
          select: ['id', 'posts.id'],
          filters: eqFilter('posts.title', 'hello'),
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
          relations: [postsRelation(db)],
        },
      ).execute();

      // The relation-prefixed filter is not applied on the main query.
      expect(statement('main').sql).toBe(
        `select \`id\`, \`id\` from \`users\` where ${ACTIVE_USERS_SQL} limit ?`,
      );
      expect(statement('relation')).toEqual({
        sql: `select \`id\`, \`author_id\` from \`posts\` where (${ACTIVE_POSTS_SQL} and (\`posts\`.\`title\` = ? and \`posts\`.\`author_id\` in (?, ?)))`,
        params: ['hello', 1, 2],
      });
    });

    it('applies the relation base condition on the unscoped relationQueries', async () => {
      const { db, statements } = createRecordingDb();

      const result = generatePaginationQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id', 'posts.id'] },
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          relations: [postsRelation(db)],
        },
      );
      const [relationQuery] = result.relationQueries;
      if (!relationQuery) throw new Error('Missing relation query');
      await relationQuery.query;

      expect(statements).toEqual([
        {
          sql: `select \`id\`, \`author_id\` from \`posts\` where ${ACTIVE_POSTS_SQL}`,
          params: [],
        },
      ]);
    });
  });

  describe('generateSelectQuery', () => {
    it('applies base conditions on the main query and the select-only relation query', async () => {
      const { db, statement } = createRecordingDb();

      const { data } = await generateSelectQuery(
        { fields: ['id', 'posts.id'], responseType: 'many' },
        {
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
          relations: [
            defineRelation({
              relationName: 'posts',
              fields: { id: posts.id },
              foreignKey: posts.authorId,
              parentKey: users.id,
              buildQuery: (select) => db.select(select).from(posts),
              where: activePosts,
            }),
          ],
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: `select \`id\`, \`id\` from \`users\` where ${ACTIVE_USERS_SQL}`,
        params: [7],
      });
      expect(statement('relation')).toEqual({
        sql: `select \`id\`, \`author_id\` from \`posts\` where (${ACTIVE_POSTS_SQL} and \`posts\`.\`author_id\` in (?, ?))`,
        params: [1, 2],
      });
      expect(data).toEqual([
        { id: 1, posts: [{ id: 10 }] },
        { id: 2, posts: [{ id: 11 }] },
      ]);
    });
  });

  describe('applyDrizzlePaginationOnQuery', () => {
    it('ANDs the base condition with client filters', async () => {
      const { db, statements } = createRecordingDb();

      const { query } = applyDrizzlePaginationOnQuery(
        toParsed({
          type: 'LIMIT_OFFSET',
          limit: 10,
          page: 1,
          select: ['id'],
          filters: eqFilter('name', 'foo'),
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id, name: users.name },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
        },
      );
      await query;

      expect(statements).toEqual([
        {
          sql: `select \`id\` from \`users\` where (${ACTIVE_USERS_SQL} and \`users\`.\`name\` = ?) limit ?`,
          params: [7, 'foo', 10],
        },
      ]);
    });

    it('keeps the base condition alongside the cursor condition', async () => {
      const { db, statements } = createRecordingDb();

      const { query } = applyDrizzlePaginationOnQuery(
        toParsed({
          type: 'CURSOR',
          limit: 10,
          cursor: 5,
          cursorProperty: 'id',
          select: ['id'],
          sortBy: [{ property: 'id', direction: 'DESC' }],
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          where: activeUsers,
        },
      );
      await query;

      expect(statements).toEqual([
        {
          sql: `select \`id\` from \`users\` where (${ACTIVE_USERS_SQL} and \`users\`.\`id\` < ?) order by \`users\`.\`id\` desc limit ?`,
          params: [7, 5, 10],
        },
      ]);
    });
  });

  describe('non-regression without `where`', () => {
    const plainPosts = (db: MySqlRemoteDatabase): ReturnType<typeof defineRelation> =>
      defineRelation({
        relationName: 'posts',
        fields: { id: posts.id, title: posts.title },
        foreignKey: posts.authorId,
        parentKey: users.id,
        buildQuery: (select) => db.select(select).from(posts),
      });

    it('generates unchanged SQL for LIMIT_OFFSET without filters', async () => {
      const { db, statement } = createRecordingDb();

      await generatePaginationQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 2, select: ['id', 'posts.id'] },
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          relations: [plainPosts(db)],
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: 'select `id`, `id` from `users` limit ? offset ?',
        params: [10, 10],
      });
      expect(statement('count')).toEqual({
        sql: 'select count(*) from `users`',
        params: [],
      });
      expect(statement('relation')).toEqual({
        sql: 'select `id`, `author_id` from `posts` where `posts`.`author_id` in (?, ?)',
        params: [1, 2],
      });
    });

    it('generates unchanged SQL for LIMIT_OFFSET with main and relation filters', async () => {
      const { db, statement } = createRecordingDb();

      await generatePaginationQuery(
        toParsed({
          type: 'LIMIT_OFFSET',
          limit: 10,
          page: 1,
          select: ['id', 'posts.id'],
          filters: {
            type: 'and',
            items: [eqFilter('name', 'foo'), eqFilter('posts.title', 'hello')].filter(
              (item) => item !== undefined,
            ),
          },
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id, name: users.name },
          buildQuery: (select) => db.select(select).from(users),
          relations: [plainPosts(db)],
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: 'select `id`, `id` from `users` where `users`.`name` = ? limit ?',
        params: ['foo', 10],
      });
      expect(statement('count')).toEqual({
        sql: 'select count(*) from `users` where `users`.`name` = ?',
        params: ['foo'],
      });
      expect(statement('relation')).toEqual({
        sql: 'select `id`, `author_id` from `posts` where (`posts`.`title` = ? and `posts`.`author_id` in (?, ?))',
        params: ['hello', 1, 2],
      });
    });

    it('generates unchanged SQL for CURSOR pagination', async () => {
      const { db, statement } = createRecordingDb();

      await generatePaginationQuery(
        toParsed({
          type: 'CURSOR',
          limit: 10,
          cursor: 5,
          cursorProperty: 'id',
          select: ['id'],
          sortBy: [{ property: 'id', direction: 'ASC' }],
        }),
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: 'select `id` from `users` where `users`.`id` > ? order by `users`.`id` asc limit ?',
        params: [5, 10],
      });
    });

    it('generates unchanged SQL for generateSelectQuery with relations', async () => {
      const { db, statement } = createRecordingDb();

      await generateSelectQuery(
        { fields: ['id', 'posts.id'], responseType: 'many' },
        {
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users),
          relations: [plainPosts(db)],
        },
      ).execute();

      expect(statement('main')).toEqual({
        sql: 'select `id`, `id` from `users`',
        params: [],
      });
      expect(statement('relation')).toEqual({
        sql: 'select `id`, `author_id` from `posts` where `posts`.`author_id` in (?, ?)',
        params: [1, 2],
      });
    });
  });

  describe('rejects .where() inside buildQuery', () => {
    const WHERE_IN_BUILD_QUERY = /already has a WHERE clause.*use the `where` option instead/;

    it('throws for the main query of generatePaginationQuery', () => {
      const { db, statements } = createRecordingDb();

      expect(() =>
        generatePaginationQuery(
          { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] },
          {
            dialect: 'mysql',
            fields: { id: users.id },
            buildQuery: (select) => db.select(select).from(users).where(activeUsers),
          },
        ),
      ).toThrow(/buildQuery of the main query .*already has a WHERE clause/);
      expect(statements).toHaveLength(0);
    });

    it('throws for a relation of generatePaginationQuery', () => {
      const { db, statements } = createRecordingDb();

      expect(() =>
        generatePaginationQuery(
          { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id', 'posts.id'] },
          {
            dialect: 'mysql',
            fields: { id: users.id },
            buildQuery: (select) => db.select(select).from(users),
            where: activeUsers,
            relations: [
              defineRelation({
                relationName: 'posts',
                fields: { id: posts.id },
                foreignKey: posts.authorId,
                parentKey: users.id,
                buildQuery: (select) => db.select(select).from(posts).where(activePosts),
              }),
            ],
          },
        ),
      ).toThrow(/buildQuery of the relation "posts" .*already has a WHERE clause/);
      expect(statements).toHaveLength(0);
    });

    it('rejects execute() before sending any SQL when only the count query has a WHERE', async () => {
      const { db, statements } = createRecordingDb();

      const result = generatePaginationQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] },
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) =>
            'count' in select
              ? db.select(select).from(users).where(activeUsers)
              : db.select(select).from(users),
        },
      );

      await expect(result.execute()).rejects.toThrow(
        /buildQuery of the count query .*already has a WHERE clause/,
      );
      expect(statements).toHaveLength(0);
    });

    it('throws for applyDrizzlePaginationOnQuery', () => {
      const { db } = createRecordingDb();

      expect(() =>
        applyDrizzlePaginationOnQuery(
          { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] },
          {
            dialect: 'mysql',
            fields: { id: users.id },
            buildQuery: (select) => db.select(select).from(users).where(activeUsers),
          },
        ),
      ).toThrow(WHERE_IN_BUILD_QUERY);
    });

    it('throws for the main query and the relations of generateSelectQuery', () => {
      const { db } = createRecordingDb();

      expect(() =>
        generateSelectQuery(
          { fields: ['id'], responseType: 'one' },
          {
            fields: { id: users.id },
            buildQuery: (select) => db.select(select).from(users).where(eq(users.id, 1)),
          },
        ),
      ).toThrow(/buildQuery of the main query .*already has a WHERE clause/);

      expect(() =>
        generateSelectQuery(
          { fields: ['id', 'posts.id'], responseType: 'many' },
          {
            fields: { id: users.id },
            buildQuery: (select) => db.select(select).from(users),
            relations: [
              defineRelation({
                relationName: 'posts',
                fields: { id: posts.id },
                foreignKey: posts.authorId,
                parentKey: users.id,
                buildQuery: (select) => db.select(select).from(posts).where(activePosts),
              }),
            ],
          },
        ),
      ).toThrow(/buildQuery of the relation "posts" .*already has a WHERE clause/);
    });

    it('detects .where() on PostgreSQL select builders too', () => {
      const pgUsers = pgTable('users', { id: integer('id').notNull() });
      const db = drizzlePg(() => Promise.resolve({ rows: [] }));

      expect(() =>
        generatePaginationQuery(
          { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] },
          {
            dialect: 'pg',
            fields: { id: pgUsers.id },
            buildQuery: (select) => db.select(select).from(pgUsers).where(eq(pgUsers.id, 1)),
          },
        ),
      ).toThrow(WHERE_IN_BUILD_QUERY);
    });

    it('accepts .where(undefined) (no condition actually set)', async () => {
      const { db, statement } = createRecordingDb();
      const optionalCondition: ReturnType<typeof and> = undefined;

      await generatePaginationQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] },
        {
          dialect: 'mysql',
          fields: { id: users.id },
          buildQuery: (select) => db.select(select).from(users).where(optionalCondition),
          where: activeUsers,
        },
      ).execute();

      expect(statement('main').sql).toBe(
        `select \`id\` from \`users\` where ${ACTIVE_USERS_SQL} limit ?`,
      );
    });
  });

  // Method-style factories (`buildQuery(select) { …this… }`) must be called
  // with their owner (config or relation) as `this`. Each factory below reads
  // `this`, so an unbound call throws a TypeError.
  describe('preserves the `this` receiver of method-style buildQuery', () => {
    it('generatePaginationQuery (LIMIT_OFFSET): main, count and relation queries', async () => {
      const { db, statements } = createRecordingDb();
      const fields = { id: users.id };
      const mainReceivers: unknown[] = [];
      const relationReceivers: unknown[] = [];

      await generatePaginationQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id', 'posts.id'] },
        {
          dialect: 'mysql',
          fields,
          buildQuery(select) {
            mainReceivers.push(this.fields);
            return db.select(select).from(users);
          },
          relations: [
            defineRelation({
              relationName: 'posts',
              fields: { id: posts.id },
              foreignKey: posts.authorId,
              parentKey: users.id,
              buildQuery(select) {
                relationReceivers.push(this.relationName);
                return db.select(select).from(posts);
              },
            }),
          ],
        },
      ).execute();

      // Main query + count query.
      expect(mainReceivers).toHaveLength(2);
      expect(mainReceivers.every((receiver) => receiver === fields)).toBe(true);
      // Unscoped `relationQueries` + scoped query built by `execute()`.
      expect(relationReceivers).toEqual(['posts', 'posts']);
      expect(statements).toHaveLength(3);
    });

    it('generatePaginationQuery (CURSOR)', async () => {
      const { db, statements } = createRecordingDb();
      const fields = { id: users.id };
      const receivers: unknown[] = [];

      await generatePaginationQuery(
        toParsed({
          type: 'CURSOR',
          limit: 10,
          cursor: 5,
          cursorProperty: 'id',
          select: ['id'],
          sortBy: [{ property: 'id', direction: 'ASC' }],
        }),
        {
          dialect: 'mysql',
          fields,
          buildQuery(select) {
            receivers.push(this.fields);
            return db.select(select).from(users);
          },
        },
      ).execute();

      expect(receivers).toHaveLength(1);
      expect(receivers[0]).toBe(fields);
      expect(statements).toHaveLength(1);
    });

    it('applyDrizzlePaginationOnQuery', async () => {
      const { db, statements } = createRecordingDb();
      const fields = { id: users.id };
      const receivers: unknown[] = [];

      const { query } = applyDrizzlePaginationOnQuery(
        { type: 'LIMIT_OFFSET', limit: 10, page: 1, select: ['id'] },
        {
          dialect: 'mysql',
          fields,
          buildQuery(select) {
            receivers.push(this.fields);
            return db.select(select).from(users);
          },
        },
      );
      await query;

      expect(receivers).toHaveLength(1);
      expect(receivers[0]).toBe(fields);
      expect(statements).toHaveLength(1);
    });

    it('generateSelectQuery: main and select-only relation queries', async () => {
      const { db, statements } = createRecordingDb();
      const fields = { id: users.id };
      const mainReceivers: unknown[] = [];
      const relationReceivers: unknown[] = [];

      await generateSelectQuery(
        { fields: ['id', 'posts.id'], responseType: 'many' },
        {
          fields,
          buildQuery(select) {
            mainReceivers.push(this.fields);
            return db.select(select).from(users);
          },
          relations: [
            defineRelation({
              relationName: 'posts',
              fields: { id: posts.id },
              foreignKey: posts.authorId,
              parentKey: users.id,
              buildQuery(select) {
                relationReceivers.push(this.relationName);
                return db.select(select).from(posts);
              },
            }),
          ],
        },
      ).execute();

      expect(mainReceivers).toHaveLength(1);
      expect(mainReceivers[0]).toBe(fields);
      expect(relationReceivers).toEqual(['posts', 'posts']);
      expect(statements).toHaveLength(2);
    });
  });
});
