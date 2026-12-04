// SPDX-FileCopyrightText: Copyright Orangebot, Inc. and Medplum contributors
// SPDX-License-Identifier: Apache-2.0
import type { WithId } from '@medplum/core';
import { createReference, isNotFound, OperationOutcomeError, Operator } from '@medplum/core';
import type { Observation, Patient, Project, ProjectMembership } from '@medplum/fhirtypes';
import type * as BullMQ from 'bullmq';
import { Worker } from 'bullmq';
import { Router } from 'express';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Mock } from 'vitest';
import { initAppServices, shutdownApp } from './app';
import { loadTestConfig } from './config/loader';
import { runInAuthenticatedContext } from './context';
import type { Repository } from './fhir/repo';
import { getGlobalSystemRepo } from './fhir/repo';
import { repoAccess } from './fhir/repository/access-tracker';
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
