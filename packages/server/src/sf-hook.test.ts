// SPDX-FileCopyrightText: Copyright Orangebot, Inc. and Medplum contributors
// SPDX-License-Identifier: Apache-2.0
import type { WithId } from '@medplum/core';
import { createReference, isNotFound, OperationOutcomeError, Operator, serverError } from '@medplum/core';
import type {
  AccessPolicy,
  Login,
  Observation,
  Patient,
  Project,
  ProjectMembership,
  Reference,
  User,
} from '@medplum/fhirtypes';
import type * as BullMQ from 'bullmq';
import { Worker } from 'bullmq';
import { Router } from 'express';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { PoolClient } from 'pg';
import type { Mock } from 'vitest';
import { initAppServices, shutdownApp } from './app';
import { loadTestConfig } from './config/loader';
import { RequestContext, runInAuthenticatedContext } from './context';
import { DatabaseMode, getDatabasePool } from './database';
import { getGlobalSystemRepo, Repository } from './fhir/repo';
import { repoAccess } from './fhir/repository/access-tracker';
import { globalLogger } from './logger';
import { requestContextStore } from './request-context-store';
import type { StrideForwardHost, StrideForwardUserEnterprise } from './sf-hook';
import { installScheduler, registerStrideForwardModules } from './sf-hook';
import { addTestUser, createTestProject, withTestContext } from './test.setup';
import { queueRegistry } from './workers/utils';

describe('StrideForward hook', () => {
  let host: StrideForwardHost;
  let projectA: WithId<Project>;
  let projectB: WithId<Project>;
  let repoA: Repository;

  beforeAll(async () => {
    const config = await loadTestConfig();
    await initAppServices(config);
    // A module file that hands its host to the test.
    const dir = mkdtempSync(join(tmpdir(), 'sf-hook-'));
    const entry = join(dir, 'capture.mjs');
    writeFileSync(
      entry,
      "export const name = 'capture';\nexport function register(host) { globalThis.__sfHost = host; }\n"
    );
    process.env.SF_MODULES = entry;
    await registerStrideForwardModules(Router());
    host = (globalThis as unknown as { __sfHost: StrideForwardHost }).__sfHost;
    const a = await createTestProject({ withRepo: true });
    projectA = a.project;
    repoA = a.repo;
    projectB = (await createTestProject()).project;
  });

  afterAll(async () => {
    delete process.env.SF_MODULES;
    await shutdownApp();
  });

  describe('withTransaction', () => {
    test('a row-security refusal (42501) is a 403, without the database message', async () => {
      const err = await withTestContext(() =>
        host
          .withTransaction(
            repoA,
            (tx) =>
              tx
                .getDatabaseClient(repoAccess.sqlWrite(['Patient'], { source: 'sf-hook.test' }))
                .query("DO $$ BEGIN RAISE EXCEPTION 'row secret detail' USING ERRCODE = '42501'; END $$"),
            { resourceTypes: ['Patient'], source: 'sf-hook.test' }
          )
          .catch((e: unknown) => e)
      );
      expect(err).toBeInstanceOf(OperationOutcomeError);
      const outcome = (err as OperationOutcomeError).outcome;
      expect(outcome.issue?.[0]?.code).toBe('forbidden');
      expect(JSON.stringify(outcome)).not.toContain('row secret detail');
    });
  });

  describe('systemRepo(projectId)', () => {
    test('writes land in that project only', async () => {
      const repo = await host.systemRepo(projectA.id);
      const patient = await withTestContext(() =>
        repo.createResource<Patient>({ resourceType: 'Patient', name: [{ family: 'Synthetic' }] })
      );
      expect(patient.meta?.project).toBe(projectA.id);
    });

    test('cannot read another project`s resources', async () => {
      const inB = await (
        await host.systemRepo(projectB.id)
      ).createResource<Patient>({ resourceType: 'Patient', name: [{ family: 'Other' }] });
      const repo = await host.systemRepo(projectA.id);
      const err = await repo.readResource<Patient>('Patient', inB.id).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(OperationOutcomeError);
      expect(isNotFound((err as OperationOutcomeError).outcome)).toBe(true);
      const found = await repo.searchResources<Patient>({
        resourceType: 'Patient',
        filters: [{ code: '_id', operator: Operator.EQUALS, value: inB.id }],
      });
      expect(found).toHaveLength(0);
    });

    test('refuses a project that does not exist', async () => {
      await expect(host.systemRepo('00000000-0000-0000-0000-000000000000')).rejects.toBeInstanceOf(
        OperationOutcomeError
      );
    });
  });

  describe('setAccounts (Medplum`s $set-accounts)', () => {
    test('sets the patient`s accounts and propagates them through its compartment, in the project only', async () => {
      // Medplum's operation records the write on the request's rate limiter, so it runs in an authenticated request.
      const { project, login, membership } = await createTestProject({
        withClient: true,
        withAccessToken: true,
        membership: { admin: true },
      });
      await runInAuthenticatedContext(
        { project, login, membership, userConfig: { resourceType: 'UserConfiguration' } },
        undefined,
        undefined,
        undefined,
        async () => {
          const repo = await host.systemRepo(project.id);
          const patient = await repo.createResource<Patient>({ resourceType: 'Patient' });
          const obs = await repo.createResource<Observation>({
            resourceType: 'Observation',
            status: 'final',
            code: { text: 'synthetic' },
            subject: { reference: 'Patient/' + patient.id },
          });
          const team = 'Organization/' + project.id;
          expect(await host.setAccounts(repo, 'Patient', patient.id, [team], true)).toBe(2);
          expect(
            (await repo.readResource<Observation>('Observation', obs.id)).meta?.accounts?.map((a) => a.reference)
          ).toStrictEqual([team]);
          expect(await host.setAccounts(repo, 'Patient', patient.id, [], true)).toBe(2);
          expect((await repo.readResource<Observation>('Observation', obs.id)).meta?.accounts ?? []).toStrictEqual([]);
          // Another project's patient is not found from this project.
          const repoB = await host.systemRepo(projectB.id);
          const inB = await repoB.createResource<Patient>({ resourceType: 'Patient' });
          const err = await host.setAccounts(repo, 'Patient', inB.id, [team], true).catch((e: unknown) => e);
          expect(err).toBeInstanceOf(OperationOutcomeError);
          expect(isNotFound((err as OperationOutcomeError).outcome)).toBe(true);
          const after = await repoB.readResource<Patient>('Patient', inB.id);
          expect(after.meta?.versionId).toBe(inB.meta?.versionId);
          expect(after.meta?.accounts ?? []).toStrictEqual([]);
        }
      );
    });

    test('patientCompartmentTypes lists the compartment`s types without Binary', () => {
      const types = host.patientCompartmentTypes();
      expect(types).toContain('Observation');
      expect(types).toContain('Encounter');
      expect(types).not.toContain('Binary');
    });
  });

  describe('userEnterprises (the signed-in user`s own practices)', () => {
    test('lists the user`s active memberships, not inactive ones, super-admin projects or other users`', async () => {
      const home = await createTestProject({ withClient: true, withAccessToken: true });
      const user = await addTestUser(home.project);
      const other = await addTestUser(home.project);
      const systemRepo = getGlobalSystemRepo();
      const second = (await createTestProject()).project;
      const inactive = (await createTestProject()).project;
      const platform = await systemRepo.createResource<Project>({
        resourceType: 'Project',
        name: 'Platform',
        superAdmin: true,
      });
      const member = (project: WithId<Project>, active?: boolean): Promise<WithId<ProjectMembership>> =>
        systemRepo.createResource<ProjectMembership>({
          resourceType: 'ProjectMembership',
          meta: { project: project.id },
          project: createReference(project),
          user: createReference(user.user),
          profile: { reference: 'Practitioner/' + randomUUID() },
          ...(active === undefined ? {} : { active }),
        });
      const inSecond = await member(second);
      await member(inactive, false);
      await member(platform);
      // A membership in another project for someone else must never appear.
      await systemRepo.createResource<ProjectMembership>({
        resourceType: 'ProjectMembership',
        meta: { project: second.id },
        project: createReference(second),
        user: createReference(other.user),
        profile: { reference: 'Practitioner/' + randomUUID() },
      });
      // async: the helper's declared type nests the callback's promise; returning it from an async function flattens it.
      const listFor = async (
        membership: WithId<ProjectMembership>,
        onBehalfOfMembership?: WithId<ProjectMembership>
      ): Promise<StrideForwardUserEnterprise[]> =>
        runInAuthenticatedContext(
          {
            project: home.project,
            login: home.login,
            membership,
            onBehalfOfMembership,
            userConfig: { resourceType: 'UserConfiguration' },
          },
          undefined,
          undefined,
          undefined,
          () => host.userEnterprises()
        );
      const list = await listFor(user.membership);
      expect(list.map((e) => e.projectId).sort()).toStrictEqual([home.project.id, second.id].sort());
      const entry = list.find((e) => e.projectId === second.id);
      expect(entry).toStrictEqual({
        projectId: second.id,
        projectName: second.name ?? '',
        membershipId: inSecond.id,
        profileType: 'Practitioner',
      });
      // On an on-behalf-of request it is the member acted for, not the client.
      const onBehalf = await listFor(home.membership, user.membership);
      expect(onBehalf.map((e) => e.projectId).sort()).toStrictEqual([home.project.id, second.id].sort());
      // A client application's own membership has no User: nothing.
      expect(await listFor(home.membership)).toStrictEqual([]);
    });

    // Codex review of 0f0d277: the bound, a deleted project, and a failed read are each tested.
    const asUser = async (
      home: Awaited<ReturnType<typeof createTestProject<{ withClient: true; withAccessToken: true }>>>,
      membership: WithId<ProjectMembership>
    ): Promise<StrideForwardUserEnterprise[]> =>
      runInAuthenticatedContext(
        { project: home.project, login: home.login, membership, userConfig: { resourceType: 'UserConfiguration' } },
        undefined,
        undefined,
        undefined,
        () => host.userEnterprises()
      );
    const addMemberships = async (
      user: { user: WithId<{ resourceType: 'User' }> },
      project: WithId<Project>,
      n: number
    ): Promise<void> => {
      const systemRepo = getGlobalSystemRepo();
      for (let i = 0; i < n; i++) {
        await systemRepo.createResource<ProjectMembership>({
          resourceType: 'ProjectMembership',
          meta: { project: project.id },
          project: createReference(project),
          user: { reference: `User/${user.user.id}` },
          profile: { reference: 'Practitioner/' + randomUUID() },
        });
      }
    };

    test('exactly 100 memberships are listed; 101 are refused', async () => {
      const home = await createTestProject({ withClient: true, withAccessToken: true });
      const user = await addTestUser(home.project);
      const second = (await createTestProject()).project;
      await addMemberships(user, second, 99);
      expect(await asUser(home, user.membership)).toHaveLength(100);
      await addMemberships(user, second, 1);
      await expect(asUser(home, user.membership)).rejects.toThrow(OperationOutcomeError);
      await expect(asUser(home, user.membership)).rejects.toThrow('Too many memberships');
    });

    test('a membership of a deleted project is left out', async () => {
      const home = await createTestProject({ withClient: true, withAccessToken: true });
      const user = await addTestUser(home.project);
      const gone = (await createTestProject()).project;
      await addMemberships(user, gone, 1);
      // Medplum deletes the Project, then its after-delete jobs read the project and fail (Gone); the delete stands.
      await getGlobalSystemRepo()
        .deleteResource('Project', gone.id)
        .catch(() => undefined);
      await expect(getGlobalSystemRepo().readResource('Project', gone.id)).rejects.toThrow('Gone');
      expect((await asUser(home, user.membership)).map((e) => e.projectId)).toStrictEqual([home.project.id]);
    });

    test('distinct projects are read in one search, never one read each (cold cache)', async () => {
      const home = await createTestProject({ withClient: true, withAccessToken: true });
      const user = await addTestUser(home.project);
      for (let i = 0; i < 5; i++) {
        await addMemberships(user, (await createTestProject()).project, 1);
      }
      const search = vi.spyOn(Repository.prototype, 'searchResources');
      const readOne = vi.spyOn(Repository.prototype, 'readResource');
      const readMany = vi.spyOn(Repository.prototype, 'readReferences');
      try {
        expect(await asUser(home, user.membership)).toHaveLength(6);
        expect(search.mock.calls.filter((c) => c[0].resourceType === 'Project')).toHaveLength(1);
        expect(readOne.mock.calls.filter((c) => c[0] === 'Project')).toHaveLength(0);
        expect(readMany).not.toHaveBeenCalled();
      } finally {
        search.mockRestore();
        readOne.mockRestore();
        readMany.mockRestore();
      }
    });

    test('a failed project search fails the call', async () => {
      const home = await createTestProject({ withClient: true, withAccessToken: true });
      const user = await addTestUser(home.project);
      const original = Repository.prototype.searchResources;
      const spy = vi.spyOn(Repository.prototype, 'searchResources').mockImplementation(function (
        this: Repository,
        ...args: Parameters<Repository['searchResources']>
      ) {
        if (args[0].resourceType === 'Project') {
          return Promise.reject(new OperationOutcomeError(serverError(new Error('disk'))));
        }
        return original.apply(this, args);
      });
      try {
        await expect(asUser(home, user.membership)).rejects.toThrow(OperationOutcomeError);
      } finally {
        spy.mockRestore();
      }
    });
  });

  describe('platform (provisioning calls; super admin only)', () => {
    const run = async <T>(
      p: Awaited<ReturnType<typeof createTestProject<{ withClient: true; withAccessToken: true }>>>,
      fn: () => Promise<T>
    ): Promise<T> =>
      runInAuthenticatedContext(
        {
          project: p.project,
          login: p.login,
          membership: p.membership,
          userConfig: { resourceType: 'UserConfiguration' },
        },
        undefined,
        undefined,
        undefined,
        fn
      ) as Promise<T>;
    const sysId = { system: 'https://fhir.strideforward.health/sid/provisioning-request', value: '' };
    let superAdmin: Awaited<ReturnType<typeof createTestProject<{ withClient: true; withAccessToken: true }>>>;
    let practice: Awaited<ReturnType<typeof createTestProject<{ withClient: true; withAccessToken: true }>>>;

    beforeAll(async () => {
      superAdmin = await createTestProject({ withClient: true, withAccessToken: true, superAdmin: true });
      practice = await createTestProject({ withClient: true, withAccessToken: true });
    });

    test('a practice`s token is refused every platform call', async () => {
      expect(await run(practice, async () => host.platform.isSuperAdmin())).toBe(false);
      expect(await run(superAdmin, async () => host.platform.isSuperAdmin())).toBe(true);
      const id = { ...sysId, value: randomUUID() };
      const calls: (() => Promise<unknown>)[] = [
        () => host.platform.findOrCreateProject('Nope', id),
        () => host.platform.setProjectSettings(practice.project.id, [{ name: 'sf-tenant-mode', valueString: 'live' }]),
        () =>
          host.platform.inviteAdmin(practice.project.id, { firstName: 'A', lastName: 'B', email: 'a@example.invalid' }),
      ];
      for (const call of calls) {
        await expect(run(practice, call)).rejects.toThrow('Forbidden');
      }
      const made = await getGlobalSystemRepo().searchResources<Project>({
        resourceType: 'Project',
        filters: [{ code: 'identifier', operator: Operator.EQUALS, value: `${id.system}|${id.value}` }],
      });
      expect(made).toStrictEqual([]);
    });

    test('findOrCreateProject makes one project per identifier, also when called concurrently', async () => {
      const id = { ...sysId, value: randomUUID() };
      const [a, b] = await Promise.all([
        run(superAdmin, () => host.platform.findOrCreateProject('Synthetic practice', id)),
        run(superAdmin, () => host.platform.findOrCreateProject('Synthetic practice', id)),
      ]);
      expect(a.projectId).toBe(b.projectId);
      expect([a.created, b.created].sort()).toStrictEqual([false, true]);
      const again = await run(superAdmin, () => host.platform.findOrCreateProject('Synthetic practice', id));
      expect(again).toStrictEqual({ projectId: a.projectId, created: false });
      const project = await getGlobalSystemRepo().readResource<Project>('Project', a.projectId);
      expect(project.name).toBe('Synthetic practice');
      expect(project.identifier).toStrictEqual([id]);
      // Medplum's own create: default access policies and a client.
      expect(project.defaultAccessPolicies?.length).toBeGreaterThan(0);
      await expect(
        run(superAdmin, () => host.platform.findOrCreateProject('x', { system: 'http://insecure', value: 'v' }))
      ).rejects.toThrow('Invalid project identifier');
    });

    // Counts the connections the hook takes from the pool and gives back; `failUnlock` makes the unlock query fail.
    const instrumentPool = (
      failUnlock = false
    ): { stats: { out: number; released: unknown[] }; restore: () => void } => {
      const pool = getDatabasePool(DatabaseMode.WRITER);
      const original = pool.connect.bind(pool) as (cb?: unknown) => Promise<PoolClient> | undefined;
      const stats = { out: 0, released: [] as unknown[] };
      // Only the hook's promise-style connect is counted and wrapped; pool.query's callback-style connect passes through.
      // Each wrapped client is restored to its own query and release when it is given back.
      const spy = vi.spyOn(pool, 'connect').mockImplementation(((cb?: unknown) => {
        if (cb !== undefined) {
          return original(cb);
        }
        return (original() as Promise<PoolClient>).then((client) => {
          stats.out++;
          const query = client.query;
          const release = client.release;
          Object.assign(client, {
            query: (...a: unknown[]) =>
              failUnlock && typeof a[0] === 'string' && a[0].includes('pg_advisory_unlock')
                ? Promise.reject(new Error('unlock failed'))
                : (query as (...q: unknown[]) => Promise<unknown>).apply(client, a),
            release: (arg?: unknown) => {
              stats.out--;
              stats.released.push(arg);
              Object.assign(client, { query, release });
              return release.call(client, arg as boolean);
            },
          });
          return client;
        });
      }) as never);
      return { stats, restore: () => spy.mockRestore() };
    };

    test('a caller waiting for another`s project create holds no database connection while it waits', async () => {
      const id = { ...sysId, value: randomUUID() };
      const key = `sf-platform-project:${id.system}|${id.value}`;
      const holder = await getDatabasePool(DatabaseMode.WRITER).connect();
      await holder.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [key]);
      const { stats, restore } = instrumentPool();
      const pending = run(superAdmin, () => host.platform.findOrCreateProject('Waiting practice', id));
      try {
        await new Promise((resolve) => {
          setTimeout(resolve, 300);
        });
        const waiting = await holder.query(
          "SELECT count(*)::int AS n FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
        );
        expect(waiting.rows[0].n).toBe(0);
        // Several tries so far, each connection given back before its back-off.
        expect(stats.released.length).toBeGreaterThan(1);
        expect(stats.out).toBe(0);
      } finally {
        await holder.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [key]);
        holder.release();
      }
      try {
        expect((await pending).created).toBe(true);
      } finally {
        restore();
      }
    });

    test('a connection whose unlock fails is destroyed, not pooled, and the call still succeeds', async () => {
      const { stats, restore } = instrumentPool(true);
      try {
        const made = await run(superAdmin, () =>
          host.platform.findOrCreateProject('Unlock failure practice', { ...sysId, value: randomUUID() })
        );
        expect(made.created).toBe(true);
      } finally {
        restore();
      }
      expect(stats.out).toBe(0);
      expect(stats.released).toContain(true);
    });

    test('setProjectSettings keeps an existing value when asked, replaces it otherwise, and refuses bad settings', async () => {
      const { projectId } = await run(superAdmin, () =>
        host.platform.findOrCreateProject('Settings practice', { ...sysId, value: randomUUID() })
      );
      const read = (): Promise<Project> => getGlobalSystemRepo().readResource<Project>('Project', projectId);
      await run(superAdmin, () =>
        host.platform.setProjectSettings(projectId, [{ name: 'sf-tenant-mode', valueString: 'pre-live' }], {
          checkReferencesOnWrite: true,
        })
      );
      await run(superAdmin, () =>
        host.platform.setProjectSettings(
          projectId,
          [
            { name: 'sf-tenant-mode', valueString: 'live' },
            { name: 'sf-synthetic', valueBoolean: true },
          ],
          { keepExisting: true }
        )
      );
      let project = await read();
      expect(project.setting).toStrictEqual([
        { name: 'sf-tenant-mode', valueString: 'pre-live' },
        { name: 'sf-synthetic', valueBoolean: true },
      ]);
      expect(project.checkReferencesOnWrite).toBe(true);
      await run(superAdmin, () =>
        host.platform.setProjectSettings(projectId, [{ name: 'sf-tenant-mode', valueString: 'test-dataset' }])
      );
      project = await read();
      expect(project.setting?.[0]).toStrictEqual({ name: 'sf-tenant-mode', valueString: 'test-dataset' });
      await expect(
        run(superAdmin, () => host.platform.setProjectSettings(projectId, [{ name: 'bad name', valueString: 'x' }]))
      ).rejects.toThrow('Invalid project setting');
      await expect(
        run(superAdmin, () =>
          host.platform.setProjectSettings(superAdmin.project.id, [{ name: 'a', valueBoolean: true }])
        )
      ).rejects.toThrow('Forbidden');
    });

    test('inviteAdmin makes one Practitioner admin and returns it again on a repeat', async () => {
      const { projectId } = await run(superAdmin, () =>
        host.platform.findOrCreateProject('Admin practice', { ...sysId, value: randomUUID() })
      );
      const person = { firstName: 'Synthetic', lastName: 'Admin', email: `admin-${randomUUID()}@Example.invalid` };
      const first = await run(superAdmin, () => host.platform.inviteAdmin(projectId, person));
      const second = await run(superAdmin, () => host.platform.inviteAdmin(projectId, person));
      expect(first.created).toBe(true);
      expect(second).toStrictEqual({ membershipId: first.membershipId, created: false });
      const membership = await getGlobalSystemRepo().readResource<ProjectMembership>(
        'ProjectMembership',
        first.membershipId
      );
      expect(membership.admin).toBe(true);
      expect(membership.project?.reference).toBe(`Project/${projectId}`);
      expect(membership.profile?.reference).toMatch(/^Practitioner\//);
      // Two concurrent invites of one person: one membership, both calls return it.
      const twin = { firstName: 'Synthetic', lastName: 'Twin', email: `twin-${randomUUID()}@example.invalid` };
      const [x, y] = await Promise.all([
        run(superAdmin, () => host.platform.inviteAdmin(projectId, twin)),
        run(superAdmin, () => host.platform.inviteAdmin(projectId, twin)),
      ]);
      expect(x.membershipId).toBe(y.membershipId);
      expect([x.created, y.created].sort()).toStrictEqual([false, true]);
      await expect(
        run(superAdmin, () => host.platform.inviteAdmin(projectId, { ...person, email: 'not-an-email' }))
      ).rejects.toThrow('Invalid admin');
    });
  });

  describe('members.invite (the request`s own practice)', () => {
    type P = Awaited<ReturnType<typeof createTestProject<{ withClient: true; withAccessToken: true }>>>;
    const run = async <T>(p: P, fn: () => Promise<T>): Promise<T> =>
      runInAuthenticatedContext(
        {
          project: p.project,
          login: p.login,
          membership: p.membership,
          userConfig: { resourceType: 'UserConfiguration' },
        },
        undefined,
        undefined,
        undefined,
        fn
      ) as Promise<T>;
    let practice: P;
    let other: P;
    let policyRef: string;

    beforeAll(async () => {
      const mfa = { setting: [{ name: 'mfaRequired', valueBoolean: true }] };
      practice = await createTestProject({ withClient: true, withAccessToken: true, project: mfa });
      other = await createTestProject({ withClient: true, withAccessToken: true, project: mfa });
      const policy = await (
        await host.systemRepo(practice.project.id)
      ).createResource<AccessPolicy>({
        resourceType: 'AccessPolicy',
        name: 'no role yet',
        resource: [{ resourceType: 'Practitioner', readonly: true }],
      });
      policyRef = `AccessPolicy/${policy.id}`;
    });

    test('invites a non-admin Practitioner with MFA and the given access, once', async () => {
      const person = { firstName: 'Synthetic', lastName: 'Member', email: `member-${randomUUID()}@Example.invalid` };
      const access = [{ policy: { reference: policyRef }, parameter: [{ name: 'capability', valueString: 'x' }] }];
      const first = await run(practice, () => host.members.invite(person, access));
      expect(first.created).toBe(true);
      expect(first.profile).toMatch(/^Practitioner\//);
      const m = await getGlobalSystemRepo().readResource<ProjectMembership>('ProjectMembership', first.membershipId);
      expect(m.admin).toBe(false);
      expect(m.project?.reference).toBe(`Project/${practice.project.id}`);
      expect(m.access).toStrictEqual(access);
      const user = await getGlobalSystemRepo().readReference<User>(m.user as Reference<User>);
      expect(user.mfaRequired).toBe(true);
      // A repeat returns the membership unchanged, even with other access.
      const again = await run(practice, () => host.members.invite(person, [{ policy: { reference: policyRef } }]));
      expect(again).toStrictEqual({ ...first, created: false });
      // Two concurrent invites of one person make one membership.
      const twin = { ...person, email: `twin-${randomUUID()}@example.invalid` };
      const [x, y] = await Promise.all([
        run(practice, () => host.members.invite(twin, access)),
        run(practice, () => host.members.invite(twin, access)),
      ]);
      expect(x.membershipId).toBe(y.membershipId);
      expect([x.created, y.created].sort()).toStrictEqual([false, true]);
    });

    test('never reaches another practice: its policies are refused and its members are not returned', async () => {
      const person = { firstName: 'Synthetic', lastName: 'Cross', email: `cross-${randomUUID()}@example.invalid` };
      // practice B naming practice A's policy is refused by Medplum's own policy check.
      await expect(
        run(other, () => host.members.invite(person, [{ policy: { reference: policyRef } }]))
      ).rejects.toThrow();
      const made = await run(practice, () => host.members.invite(person, [{ policy: { reference: policyRef } }]));
      const m = await getGlobalSystemRepo().readResource<ProjectMembership>('ProjectMembership', made.membershipId);
      expect(m.project?.reference).toBe(`Project/${practice.project.id}`);
    });

    test('deactivate makes the membership inactive and revokes its Logins only; other practices cannot reach it', async () => {
      const person = { firstName: 'Synthetic', lastName: 'Leaver', email: `leaver-${randomUUID()}@example.invalid` };
      const access = [{ policy: { reference: policyRef } }];
      const made = await run(practice, () => host.members.invite(person, access));
      const m = await getGlobalSystemRepo().readResource<ProjectMembership>('ProjectMembership', made.membershipId);
      const sys = getGlobalSystemRepo();
      const login = (membership: string, project: string, revoked?: boolean): Promise<WithId<Login>> =>
        sys.createResource<Login>({
          resourceType: 'Login',
          user: m.user,
          membership: { reference: membership },
          project: { reference: project },
          authMethod: 'password',
          authTime: new Date().toISOString(),
          ...(revoked ? { revoked } : {}),
        });
      const mine = [
        await login(`ProjectMembership/${m.id}`, `Project/${practice.project.id}`),
        await login(`ProjectMembership/${m.id}`, `Project/${practice.project.id}`),
      ];
      // The same user's Login in another practice is not this membership's: it stays.
      const elsewhere = await login(`ProjectMembership/${randomUUID()}`, `Project/${other.project.id}`);
      await expect(run(other, () => host.members.deactivate(m.id))).rejects.toThrow('Not found');
      const first = await run(practice, () => host.members.deactivate(m.id));
      expect(first).toStrictEqual({ changed: true, revokedLogins: 2, complete: true });
      expect((await sys.readResource<ProjectMembership>('ProjectMembership', m.id)).active).toBe(false);
      for (const l of mine) {
        expect((await sys.readResource<Login>('Login', l.id)).revoked).toBe(true);
      }
      expect((await sys.readResource<Login>('Login', elsewhere.id)).revoked).toBeUndefined();
      // A repeat changes nothing; a Login opened since is revoked too.
      await login(`ProjectMembership/${m.id}`, `Project/${practice.project.id}`);
      expect(await run(practice, () => host.members.deactivate(m.id))).toStrictEqual({
        changed: false,
        revokedLogins: 1,
        complete: true,
      });
    });

    test('deactivate revokes every Login across pages, skipping revoked ones and other memberships', async () => {
      const person = {
        firstName: 'Synthetic',
        lastName: 'Frequent',
        email: `frequent-${randomUUID()}@example.invalid`,
      };
      const made = await run(practice, () => host.members.invite(person, [{ policy: { reference: policyRef } }]));
      const m = await getGlobalSystemRepo().readResource<ProjectMembership>('ProjectMembership', made.membershipId);
      const sys = getGlobalSystemRepo();
      const make = (membership: string, revoked: boolean): Promise<WithId<Login>> =>
        sys.createResource<Login>({
          resourceType: 'Login',
          user: m.user,
          membership: { reference: membership },
          project: { reference: `Project/${practice.project.id}` },
          authMethod: 'password',
          authTime: new Date().toISOString(),
          ...(revoked ? { revoked } : {}),
        });
      const open: WithId<Login>[] = [];
      for (let i = 0; i < 230; i++) {
        // Every fifth already revoked (a sign-out), every seventh another membership's: more than two pages in all.
        if (i % 7 === 0) {
          await make(`ProjectMembership/${randomUUID()}`, false);
        } else if (i % 5 === 0) {
          await make(`ProjectMembership/${m.id}`, true);
        } else {
          open.push(await make(`ProjectMembership/${m.id}`, false));
        }
      }
      const r = await run(practice, () => host.members.deactivate(m.id));
      expect(r).toStrictEqual({ changed: true, revokedLogins: open.length, complete: true });
      for (const l of open) {
        expect((await sys.readResource<Login>('Login', l.id)).revoked).toBe(true);
      }
    }, 120_000);

    test('deactivate from a job names the project; inside a request it must be the request`s own', async () => {
      const person = { firstName: 'Synthetic', lastName: 'Retried', email: `retried-${randomUUID()}@example.invalid` };
      const made = await run(practice, () => host.members.invite(person, [{ policy: { reference: policyRef } }]));
      const sys = getGlobalSystemRepo();
      const m = await sys.readResource<ProjectMembership>('ProjectMembership', made.membershipId);
      const open = await sys.createResource<Login>({
        resourceType: 'Login',
        user: m.user,
        membership: { reference: `ProjectMembership/${m.id}` },
        project: { reference: `Project/${practice.project.id}` },
        authMethod: 'password',
        authTime: new Date().toISOString(),
      });
      // Inside a request, another project is refused.
      await expect(run(practice, () => host.members.deactivate(m.id, { projectId: other.project.id }))).rejects.toThrow(
        'Forbidden'
      );
      // An unauthenticated request (a plain RequestContext) is not a job: refused, and nothing changes.
      await expect(
        requestContextStore.run(new RequestContext('r1', 't1'), () =>
          host.members.deactivate(m.id, { projectId: practice.project.id })
        )
      ).rejects.toThrow('Forbidden');
      expect((await sys.readResource<ProjectMembership>('ProjectMembership', m.id)).active).not.toBe(false);
      expect((await sys.readResource<Login>('Login', open.id)).revoked).not.toBe(true);
      // A job (no request): the project is required, and must hold the membership.
      await expect(host.members.deactivate(m.id)).rejects.toThrow('Invalid project id');
      await expect(host.members.deactivate(m.id, { projectId: other.project.id })).rejects.toThrow('Not found');
      expect(await host.members.deactivate(m.id, { projectId: practice.project.id })).toStrictEqual({
        changed: true,
        revokedLogins: 1,
        complete: true,
      });
      expect((await sys.readResource<Login>('Login', open.id)).revoked).toBe(true);
    });

    test('deactivate refuses a project admin unless the caller is one, a bad id and a super admin', async () => {
      const sys = getGlobalSystemRepo();
      const adminMember = await sys.createResource<ProjectMembership>({
        resourceType: 'ProjectMembership',
        project: { reference: `Project/${practice.project.id}` },
        user: { reference: `User/${randomUUID()}` },
        profile: { reference: `Practitioner/${randomUUID()}` },
        admin: true,
      });
      expect(practice.membership.admin).not.toBe(true);
      await expect(run(practice, () => host.members.deactivate(adminMember.id))).rejects.toThrow('Forbidden');
      expect((await sys.readResource<ProjectMembership>('ProjectMembership', adminMember.id)).active).not.toBe(false);
      const asAdmin = { ...practice, membership: { ...practice.membership, admin: true } };
      expect(await run(asAdmin, () => host.members.deactivate(adminMember.id))).toStrictEqual({
        changed: true,
        revokedLogins: 0,
        complete: true,
      });
      await expect(run(practice, () => host.members.deactivate('not a valid id!'))).rejects.toThrow(
        'Invalid membership id'
      );
      await expect(run(practice, () => host.members.deactivate(randomUUID()))).rejects.toThrow('Not found');
      const superAdmin = await createTestProject({ withClient: true, withAccessToken: true, superAdmin: true });
      await expect(run(superAdmin, () => host.members.deactivate(adminMember.id))).rejects.toThrow('Forbidden');
    });

    test('refuses malformed input, no access, a super admin and a project without mfaRequired', async () => {
      const person = { firstName: 'Synthetic', lastName: 'Bad', email: `bad-${randomUUID()}@example.invalid` };
      const ok = [{ policy: { reference: policyRef } }];
      await expect(run(practice, () => host.members.invite(person, []))).rejects.toThrow('Invalid member');
      await expect(
        run(practice, () =>
          host.members.invite(
            person,
            Array.from({ length: 21 }, () => ok[0])
          )
        )
      ).rejects.toThrow('Invalid member');
      await expect(
        run(practice, () => host.members.invite(person, [{ policy: { reference: 'Patient/1' } }]))
      ).rejects.toThrow('Invalid member');
      await expect(run(practice, () => host.members.invite({ ...person, email: 'nope' }, ok))).rejects.toThrow(
        'Invalid member'
      );
      // Parameter values are spliced into the policy's JSON text by Medplum: only plain strings and references pass.
      const injected = [
        { name: 'scope', valueString: 'x","resourceType":"*","criteria":"' },
        { name: 'scope', valueString: 'a\\b' },
        { name: 'scope', valueString: '%profile' },
        { name: 'org', valueReference: { reference: 'Organization/1","x":"y' } },
        { name: 'org', valueReference: { reference: 'Organization/1', display: 'extra' } },
        { name: 'scope', valueString: 'ok', valueBoolean: true },
        { name: 'patient', valueReference: { reference: 'Patient/1' } },
        { name: 'profile', valueString: 'x' },
        // Prefixes of Medplum's own names would rewrite its %profile and %patient placeholders.
        { name: 'p', valueString: 'x' },
        { name: 'pro', valueString: 'x' },
        { name: 'profil', valueReference: { reference: 'Practitioner/123' } },
        { name: 'pa', valueString: 'x' },
        { name: 'patien', valueString: 'x' },
      ];
      for (const parameter of injected) {
        await expect(
          run(practice, () =>
            host.members.invite(person, [{ policy: { reference: policyRef }, parameter: [parameter as never] }])
          )
        ).rejects.toThrow('Invalid member');
      }
      const superAdmin = await createTestProject({ withClient: true, withAccessToken: true, superAdmin: true });
      await expect(run(superAdmin, () => host.members.invite(person, ok))).rejects.toThrow('Forbidden');
      const noMfa = await createTestProject({ withClient: true, withAccessToken: true });
      await expect(run(noMfa, () => host.members.invite(person, ok))).rejects.toThrow('Precondition Failed');
    });
  });

  describe('jobs', () => {
    const workerFor = (name: string): unknown[] | undefined =>
      (Worker as unknown as Mock).mock.calls.find((c) => c[0] === name);
    const processorFor = (name: string): ((job: { data: unknown }) => Promise<void>) | undefined =>
      workerFor(name)?.[1] as ((job: { data: unknown }) => Promise<void>) | undefined;

    test('a tenant queue requires an enterprise on enqueue and hands it to the handler with the data', async () => {
      const seen: unknown[] = [];
      const queue = await host.jobs.register('sf-test-dispatch', { scope: 'tenant' }, async (job) => {
        seen.push(job);
      });
      expect(queueRegistry.get('sf-test-dispatch')).toBeDefined();
      await expect(queue.add({ operationId: 'op-1' })).rejects.toThrow(/enterpriseId/);
      await queue.add({ operationId: 'op-1' }, { enterpriseId: 'proj-a' });
      const added = (queueRegistry.get('sf-test-dispatch') as unknown as { add: Mock }).add.mock.calls.at(-1);
      expect(added?.[1]).toEqual({ enterpriseId: 'proj-a', data: { operationId: 'op-1' } });
      await processorFor('sf-test-dispatch')?.({ data: added?.[1] });
      expect(seen).toEqual([{ enterpriseId: 'proj-a', data: { operationId: 'op-1' } }]);
    });

    test('job ids are namespaced by enterprise, never collide, and pass BullMQ`s own id validation', async () => {
      const queue = await host.jobs.register('sf-test-ids', { scope: 'tenant' }, async () => undefined);
      await queue.add({}, { enterpriseId: 'proj-a', jobId: 'same' });
      await queue.add({}, { enterpriseId: 'proj-b', jobId: 'same' });
      await queue.add({}, { enterpriseId: '6f1c1f2e-9a4b-4f6a', jobId: '12345' });
      const ids = (queueRegistry.get('sf-test-ids') as unknown as { add: Mock }).add.mock.calls.map(
        (c) => (c[2] as { jobId?: string }).jobId
      );
      expect(ids).toEqual(['proj-a__same', 'proj-b__same', '6f1c1f2e-9a4b-4f6a__12345']);
      // The real BullMQ (not the test mock) validates each generated id.
      const real = await vi.importActual<typeof BullMQ>('bullmq');
      const validate = (real.Job.prototype as unknown as { validateOptions: (this: unknown, d: unknown) => void })
        .validateOptions;
      for (const jobId of ids) {
        expect(() => validate.call({ opts: { jobId } }, { data: '{}' })).not.toThrow();
      }
      expect(() => validate.call({ opts: { jobId: 'proj-a:same' } }, { data: '{}' })).toThrow(/cannot contain/);
      await expect(queue.add({}, { enterpriseId: 'proj-a', jobId: 'has:colon' })).rejects.toThrow(/jobId/);
    });

    test('a tenant job without a valid enterprise is refused at dequeue; consecutive jobs each get their own enterprise', async () => {
      const seen: (string | undefined)[] = [];
      await host.jobs.register('sf-test-dequeue', { scope: 'tenant' }, async (job) => {
        seen.push(job.enterpriseId);
      });
      const run = processorFor('sf-test-dequeue');
      await expect(run?.({ data: { data: {} } })).rejects.toThrow(/enterpriseId/);
      await expect(run?.({ data: { enterpriseId: 'bad id!', data: {} } })).rejects.toThrow(/enterpriseId/);
      await run?.({ data: { enterpriseId: 'proj-a', data: {} } });
      await run?.({ data: { enterpriseId: 'proj-b', data: {} } });
      expect(seen).toEqual(['proj-a', 'proj-b']);
    });

    test('a platform queue carries no enterprise and may repeat; a tenant queue may not repeat', async () => {
      await host.jobs.register('sf-test-sweep', { scope: 'platform', everyMs: 5000 }, async () => undefined);
      const q = queueRegistry.get('sf-test-sweep') as unknown as { upsertJobScheduler: Mock };
      expect(q.upsertJobScheduler).toHaveBeenCalledWith(
        'sf-test-sweep:every',
        { every: 5000 },
        expect.objectContaining({ name: 'sf-test-sweep' })
      );
      await expect(
        host.jobs.register('sf-test-bad-repeat', { scope: 'tenant', everyMs: 5000 } as never, async () => undefined)
      ).rejects.toThrow(/platform/);
    });

    test('workers get Medplum`s BullMQ settings (concurrency, job retention) and its global concurrency', async () => {
      await host.jobs.register('sf-test-config', { scope: 'platform' }, async () => undefined);
      const options = workerFor('sf-test-config')?.[2] as Record<string, unknown>;
      expect(options).toMatchObject({ concurrency: 20, removeOnComplete: { count: 1 }, removeOnFail: { count: 1 } });
      const q = queueRegistry.get('sf-test-config') as unknown as {
        removeGlobalConcurrency: Mock;
        setGlobalConcurrency: Mock;
      };
      expect(q.removeGlobalConcurrency.mock.calls.length + q.setGlobalConcurrency.mock.calls.length).toBeGreaterThan(0);
    });

    test('installing the repeating job propagates a failure (registration awaits it, so startup fails)', async () => {
      const failing = { upsertJobScheduler: vi.fn().mockRejectedValue(new Error('redis down')) };
      await expect(installScheduler(failing as never, 'sf-test-x', 5000)).rejects.toThrow('redis down');
      const ok = { upsertJobScheduler: vi.fn().mockResolvedValue(undefined) };
      await installScheduler(ok as never, 'sf-test-x', 5000);
      expect(ok.upsertJobScheduler).toHaveBeenCalledWith(
        'sf-test-x:every',
        { every: 5000 },
        { name: 'sf-test-x', data: {} }
      );
    });

    describe('observing job runs', () => {
      type Run = Record<string, unknown>;
      const runs: Run[] = [];
      beforeAll(() => {
        host.jobs.observe((run) => {
          runs.push(run as unknown as Run);
        });
      });

      test('an observer gets one record per run: queue, enterprise, times, outcome and attempt, never the job data', async () => {
        await host.jobs.register('sf-test-observe-ok', { scope: 'tenant' }, async () => undefined);
        runs.length = 0;
        const before = Date.now();
        await processorFor('sf-test-observe-ok')?.({
          data: { enterpriseId: 'proj-a', data: { patient: 'Patient/secret' } },
          attemptsMade: 0,
          opts: { attempts: 3 },
        } as never);
        expect(runs).toHaveLength(1);
        const run = runs[0];
        expect(Object.keys(run).sort()).toEqual(
          ['attempt', 'enterpriseId', 'final', 'finishedAt', 'outcome', 'queue', 'startedAt'].sort()
        );
        expect(run).toMatchObject({
          queue: 'sf-test-observe-ok',
          enterpriseId: 'proj-a',
          outcome: 'completed',
          attempt: 1,
          final: true,
        });
        expect((run.startedAt as Date).getTime()).toBeGreaterThanOrEqual(before);
        expect((run.finishedAt as Date).getTime()).toBeGreaterThanOrEqual((run.startedAt as Date).getTime());
        expect(JSON.stringify(run)).not.toContain('secret');
      });

      test('a failed run carries only the error`s class name; it is final when no retry is left or it cannot be retried', async () => {
        await host.jobs.register('sf-test-observe-fail', { scope: 'platform' }, async () => {
          throw new TypeError('Patient/secret broke');
        });
        runs.length = 0;
        const run = processorFor('sf-test-observe-fail');
        await expect(run?.({ data: { data: {} }, attemptsMade: 0, opts: { attempts: 3 } } as never)).rejects.toThrow(
          TypeError
        );
        await expect(run?.({ data: { data: {} }, attemptsMade: 2, opts: { attempts: 3 } } as never)).rejects.toThrow(
          TypeError
        );
        expect(runs.map((r) => [r.outcome, r.attempt, r.final, r.errorName, r.enterpriseId])).toEqual([
          ['failed', 1, false, 'TypeError', undefined],
          ['failed', 3, true, 'TypeError', undefined],
        ]);
        expect(JSON.stringify(runs)).not.toContain('secret');
        runs.length = 0;
        await expect(
          processorFor('sf-test-observe-ok')?.({ data: { data: {} }, attemptsMade: 0, opts: { attempts: 3 } } as never)
        ).rejects.toThrow(/enterpriseId/);
        expect(runs.map((r) => [r.outcome, r.final, r.errorName])).toEqual([['failed', true, 'UnrecoverableError']]);
      });

      test('an error named UnrecoverableError from another copy of BullMQ is final too, as BullMQ treats it', async () => {
        await host.jobs.register('sf-test-observe-named', { scope: 'platform' }, async () => {
          throw Object.assign(new Error('elsewhere'), { name: 'UnrecoverableError' });
        });
        runs.length = 0;
        await expect(
          processorFor('sf-test-observe-named')?.({
            data: { data: {} },
            attemptsMade: 0,
            opts: { attempts: 5 },
          } as never)
        ).rejects.toThrow('elsewhere');
        expect(runs.map((r) => [r.outcome, r.final, r.errorName])).toEqual([['failed', true, 'UnrecoverableError']]);
      });

      test('an observer that throws or rejects never changes the job`s outcome', async () => {
        host.jobs.observe(() => {
          throw new Error('observer broke');
        });
        host.jobs.observe(async () => {
          throw new Error('observer rejected');
        });
        await host.jobs.register('sf-test-observe-safe', { scope: 'platform' }, async () => undefined);
        await expect(
          processorFor('sf-test-observe-safe')?.({ data: { data: {} }, attemptsMade: 0, opts: {} } as never)
        ).resolves.toBeUndefined();
      });
    });

    describe('logging failed jobs', () => {
      type Handler = (...args: unknown[]) => void;
      const handlerFor = (name: string, event: string): Handler | undefined => {
        const index = (Worker as unknown as Mock).mock.calls.findIndex((c) => c[0] === name);
        const instance = (Worker as unknown as Mock).mock.results[index]?.value as { on: Mock } | undefined;
        return instance?.on.mock.calls.find((c) => c[0] === event)?.[1] as Handler | undefined;
      };

      test('a failed run of an SF queue`s job is logged at error level: queue, job, enterprise, attempts, class and frames, never the data or message', async () => {
        await host.jobs.register('sf-test-log-fail', { scope: 'tenant' }, async () => {
          throw new Error('Patient/secret could not be routed');
        });
        const onFailed = handlerFor('sf-test-log-fail', 'failed');
        expect(onFailed).toBeDefined();
        const error = vi.spyOn(globalLogger, 'error').mockImplementation(() => undefined);
        try {
          const err = new Error('Patient/secret could not be routed');
          onFailed?.(
            {
              name: 'sf-test-log-fail',
              id: 'proj-a__op-1',
              data: { enterpriseId: 'proj-a', data: { patient: 'Patient/secret' } },
              attemptsMade: 1,
              opts: { attempts: 3 },
            },
            err,
            'active'
          );
          onFailed?.(
            { name: 'sf-test-log-fail', id: 'proj-a__op-1', data: {}, attemptsMade: 3, opts: { attempts: 3 } },
            err
          );
          expect(error).toHaveBeenCalledTimes(2);
          const [msg, fields] = error.mock.calls[0] as [string, Record<string, unknown>];
          expect(msg).toBe('StrideForward job failed');
          expect(fields).toMatchObject({
            queue: 'sf-test-log-fail',
            jobName: 'sf-test-log-fail',
            jobId: 'proj-a__op-1',
            enterpriseId: 'proj-a',
            attemptsMade: 1,
            maxAttempts: 3,
            final: false,
            errorType: 'Error',
          });
          expect((fields.stack as string[]).length).toBeGreaterThan(0);
          expect((fields.stack as string[]).every((f) => f.startsWith('at '))).toBe(true);
          expect((error.mock.calls[1] as [string, Record<string, unknown>])[1]).toMatchObject({
            attemptsMade: 3,
            final: true,
          });
          expect(JSON.stringify(error.mock.calls)).not.toContain('secret');
        } finally {
          error.mockRestore();
        }
      });

      test('an unrecoverable failure is final on its first attempt and an OperationOutcome keeps its issue code; worker errors are logged too', async () => {
        await host.jobs.register('sf-test-log-final', { scope: 'platform' }, async () => undefined);
        const error = vi.spyOn(globalLogger, 'error').mockImplementation(() => undefined);
        try {
          handlerFor('sf-test-log-final', 'failed')?.(
            { name: 'sf-test-log-final', id: '7', data: {}, attemptsMade: 1, opts: { attempts: 5 } },
            Object.assign(new Error('elsewhere Patient/secret'), { name: 'UnrecoverableError' })
          );
          handlerFor('sf-test-log-final', 'failed')?.(
            { name: 'sf-test-log-final', id: '8', data: {}, attemptsMade: 1, opts: { attempts: 5 } },
            new OperationOutcomeError(serverError(new Error('Patient/secret')))
          );
          handlerFor('sf-test-log-final', 'error')?.(Object.assign(new Error('Patient/secret'), { code: '57P01' }));
          const logged = error.mock.calls.map((c) => [c[0], c[1]] as [string, Record<string, unknown>]);
          expect(logged[0][1]).toMatchObject({ final: true, errorType: 'UnrecoverableError' });
          expect(logged[0][1].enterpriseId).toBeUndefined();
          expect(logged[1][1]).toMatchObject({
            final: false,
            errorType: 'OperationOutcomeError',
            outcomeCode: 'exception',
          });
          expect(logged[2]).toEqual([
            'StrideForward job worker error',
            expect.objectContaining({ queue: 'sf-test-log-final', errorType: 'Error', sqlState: '57P01' }),
          ]);
          expect(JSON.stringify(error.mock.calls)).not.toContain('secret');
        } finally {
          error.mockRestore();
        }
      });

      test('a message spread over lines that look like stack frames is never logged, by either handler', async () => {
        await host.jobs.register('sf-test-log-multiline', { scope: 'platform' }, async () => undefined);
        const error = vi.spyOn(globalLogger, 'error').mockImplementation(() => undefined);
        try {
          const err = new Error('Synthetic failure\n    at Patient/SYNTHETIC-SECRET\n    at /x/Patient-SECRET.js:1:1');
          handlerFor('sf-test-log-multiline', 'failed')?.(
            { name: 'sf-test-log-multiline', id: '9', data: {}, attemptsMade: 1, opts: { attempts: 1 } },
            err
          );
          handlerFor('sf-test-log-multiline', 'error')?.(err);
          const logged = error.mock.calls.map((c) => c[1] as Record<string, unknown>);
          expect(logged).toHaveLength(2);
          for (const fields of logged) {
            expect((fields.stack as string[]).length).toBeGreaterThan(0);
          }
          // A message changed after the stack was formatted is no longer in it: no frames rather than a guess.
          const changed = new Error('Patient/SECRET original');
          expect(changed.stack).toContain('SECRET'); // V8 formats the stack on first read
          changed.message = 'zq-replaced';
          handlerFor('sf-test-log-multiline', 'error')?.(changed);
          expect((error.mock.calls[2]?.[1] as Record<string, unknown>).stack).toBeUndefined();
          expect(JSON.stringify(error.mock.calls)).not.toMatch(/SECRET/);
        } finally {
          error.mockRestore();
        }
      });
    });

    test('queue names are namespaced and registered once', async () => {
      await expect(host.jobs.register('not-namespaced', { scope: 'platform' }, async () => undefined)).rejects.toThrow(
        /sf-/
      );
      await expect(host.jobs.register('sf-test-dispatch', { scope: 'tenant' }, async () => undefined)).rejects.toThrow(
        /already/
      );
    });
  });
});
