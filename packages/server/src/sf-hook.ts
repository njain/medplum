// SPDX-FileCopyrightText: Copyright Orangebot, Inc. and Medplum contributors
// SPDX-License-Identifier: Apache-2.0
import type { WithId } from '@medplum/core';
import * as medplumCore from '@medplum/core';
import type {
  Identifier,
  Login,
  Project,
  ProjectMembership,
  ProjectMembershipAccess,
  ProjectSetting,
  ResourceType,
} from '@medplum/fhirtypes';
import { Queue, UnrecoverableError, Worker } from 'bullmq';
import type { NextFunction, Request, Response, Router } from 'express';
import { Router as createRouter } from 'express';
import { inviteUser } from './admin/invite';
import { getConfig } from './config/loader';
import type { MedplumBullmqConfig } from './config/types';
import { AuthenticatedRequestContext, getAuthenticatedContext, tryGetRequestContext } from './context';
import { DatabaseMode, getDatabasePool } from './database';
import { createProject } from './fhir/operations/projectinit';
import { setResourceAccounts } from './fhir/operations/set-accounts';
import { sendOutcome } from './fhir/outcomes';
import { getPatientCompartments } from './fhir/patient';
import { getGlobalSystemRepo, Repository } from './fhir/repo';
import type { TransactionSqlOptions } from './fhir/repository/access-tracker';
import { repoAccess } from './fhir/repository/access-tracker';
import { PLACEHOLDER_SHARD_ID } from './fhir/sharding';
import { getLogger } from './logger';
import { authenticateRequest } from './oauth/middleware';
import { applyGlobalConcurrency, defaultQueueOptions, queueRegistry } from './workers/utils';

/** What a handler receives: tenant jobs carry the enterprise they were enqueued for; platform jobs carry none. */
export interface StrideForwardJob {
  readonly enterpriseId?: string;
  readonly data: Record<string, unknown>;
}

/** A module's background job queue: `add` from any node; the handler runs on nodes whose workers are enabled. */
export interface StrideForwardQueue {
  /** Tenant queues require `enterpriseId`; job ids are namespaced by it, so enterprises never collide. */
  add(
    data: Record<string, unknown>,
    options?: { enterpriseId?: string; jobId?: string; delayMs?: number }
  ): Promise<void>;
}

/**
 * `tenant`: every job belongs to one enterprise, checked on enqueue and again on dequeue (architecture standards §5;
 * AGENTS.md rule 9); the handler re-establishes its tenant context from `job.enterpriseId` for each job. `platform`:
 * work across enterprises by design (the outbox sweeper), the only kind that may repeat.
 */
export type StrideForwardJobScope =
  { readonly scope: 'tenant' } | { readonly scope: 'platform'; readonly everyMs?: number };

/**
 * One run of a StrideForward job, for observers (trust-layer brief §7f item 2: job health). Never the job's data or the
 * error's message, either of which may name a patient: only the error's class name.
 */
export interface StrideForwardJobRun {
  readonly queue: string;
  /** Tenant jobs only. */
  readonly enterpriseId?: string;
  readonly startedAt: Date;
  readonly finishedAt: Date;
  readonly outcome: 'completed' | 'failed';
  /** 1 for the first try. */
  readonly attempt: number;
  /** No retry follows: completed, out of attempts, or not retryable (UnrecoverableError). */
  readonly final: boolean;
  readonly errorName?: string;
}

export interface StrideForwardJobs {
  /**
   * Registers a queue named `sf-<module>-<job>` on Medplum's BullMQ connection and in its queue registry (closed on
   * shutdown), with Medplum's BullMQ settings (concurrency, job retention, global concurrency; per-queue overrides in
   * `workers.bullmq.<name>`). Its worker runs where MEDPLUM_WORKERS_ENABLED includes the queue name or '*' (sf-jobs),
   * never on request nodes configured with an empty list. Resolves once the queue and any repeating job are installed,
   * so a failure fails the module's registration and the server's startup.
   */
  register(
    name: string,
    scope: StrideForwardJobScope,
    handler: (job: StrideForwardJob) => Promise<void>
  ): Promise<StrideForwardQueue>;
  /**
   * Calls `listener` after every StrideForward job this node's workers run, completed or failed. A listener that throws
   * or rejects is logged (its error class only) and never changes the job's outcome; the job does not wait for it.
   */
  observe(listener: (run: StrideForwardJobRun) => void | Promise<void>): void;
}

export interface StrideForwardHost {
  /** Mounted at /sf/<name>/; every request is already authenticated by Medplum's own middleware. */
  readonly router: Router;
  readonly getAuthenticatedContext: typeof getAuthenticatedContext;
  readonly repoAccess: typeof repoAccess;
  readonly DatabaseMode: typeof DatabaseMode;
  readonly getDatabasePool: typeof getDatabasePool;
  readonly sendOutcome: typeof sendOutcome;
  /**
   * Runs `callback` in one transaction on `repo` (FHIR writes through the transaction-scoped repository, module SQL
   * through its `getDatabaseClient`). Deferred constraints are checked before the callback returns, and a raw Postgres
   * error from module SQL is replaced by a generic OperationOutcomeError before Medplum wraps it, so database messages
   * never reach the client. Modules must not register pre-commit callbacks on `tx`.
   */
  readonly withTransaction: <T>(
    repo: Repository,
    callback: (tx: Repository) => Promise<T>,
    options: TransactionSqlOptions
  ) => Promise<T>;
  /** Call per use: inside a request it returns the logger carrying that request's project, request and trace ids. */
  readonly getLogger: typeof getLogger;
  readonly core: typeof medplumCore;
  /** Background jobs on Medplum's worker framework. */
  readonly jobs: StrideForwardJobs;
  /**
   * A repository with full access inside one project only (project admin, no access policy), for jobs that must write
   * FHIR (Tasks for rejected charges or unpriced visits). Medplum's own project system repository is not limited to the
   * project; this one reads and writes nothing outside it. Fails for a project that does not exist.
   */
  readonly systemRepo: (projectId: string) => Promise<Repository>;
  /**
   * Medplum's own `$set-accounts` (setResourceAccounts): sets the resource's `meta.accounts` and, with `propagate` on
   * a Patient, adds and removes the changed accounts on every resource in its compartment (one write each; the
   * compartment search runs as `repo`, so it stays in the project). `repo` must be a project admin (`systemRepo`).
   * Needs a request context (Medplum's rate limiter): call it from a route, not a job.
   * @returns Medplum's `resourcesUpdated` (the target included).
   */
  readonly setAccounts: (
    repo: Repository,
    resourceType: ResourceType,
    id: string,
    accounts: readonly string[],
    propagate: boolean
  ) => Promise<number>;
  /** The resource types in Medplum's Patient compartment definition, Binary excluded (it has no search). */
  readonly patientCompartmentTypes: () => string[];
  /**
   * The signed-in user's own active memberships across projects (the practice switcher, F-01.1 task 6). Takes no
   * argument: it reads the user from the authenticated request (the member acted for, on on-behalf-of requests), so a
   * module can never list someone else's. Super-admin projects (the platform, not a practice) and inactive memberships
   * are left out; a login without a User (a client application, a bot) gets an empty list. Call from a route.
   */
  readonly userEnterprises: () => Promise<StrideForwardUserEnterprise[]>;
  /**
   * Platform calls for the provisioning module (track B brief §3.2; fork patch 2). Every call except `isSuperAdmin`
   * refuses (forbidden) unless the request's login is in a super-admin project, so a practice's token can never create
   * or change a project through a module. Each call is safe to repeat: a resumed provisioning run finds what an earlier
   * run made. Call from a route.
   */
  readonly platform: StrideForwardPlatform;
  /**
   * Staff of the request's own practice (track B brief §3.4; fork patch 3). The project is always the authenticated
   * request's project, so a module can never reach another practice's members. The module checks the caller's
   * capability (users.manage) before calling. Call from a route.
   */
  readonly members: StrideForwardMembers;
}

export interface StrideForwardMembers {
  /**
   * A Practitioner member of the request's project for `email`, invited by Medplum's own invite without sending email,
   * never as a project admin, with MFA required on a new user. `access` becomes the membership's access entries (one to
   * twenty, each naming an AccessPolicy of the project), so a new member never falls back to Medplum's legacy full
   * access. Refused (forbidden) in a super-admin project, and refused (precondition failed) unless the project's
   * `mfaRequired` setting is on, because an existing user's own flag is not changed by an invite. An existing membership
   * of that user in the project, active or not, is returned as it is (`created` false) and not changed; a concurrent
   * invite of the same person returns the winner's membership.
   */
  invite(
    person: { firstName: string; lastName: string; email: string },
    access: readonly ProjectMembershipAccess[]
  ): Promise<{ membershipId: string; profile: string; created: boolean }>;
  /**
   * Deactivates a membership of the request's project and revokes every Login made with it (AC-22.1.6): Medplum then
   * refuses its access and refresh tokens at their next use and the user cannot sign in to the project. A membership
   * of another project is not found. A project admin's membership is refused (forbidden) unless the caller's own
   * membership is a project admin. Safe to repeat: an inactive membership is left as it is and any Login still open
   * for it is revoked. The membership's inactive flag is what stops access (Medplum checks it on every token use,
   * refresh and sign-in); revoking the Logins also keeps a later reactivation from reviving an old session. At most
   * 10,000 of the user's Logins in the project are read: `complete` is false when that bound stopped the scan.
   *
   * From a job (no request), `options.projectId` names the practice, as the job's own enterprise does: the module's
   * retry of a deactivation it recorded and authorised in a request. Inside a request the option must be absent or the
   * request's own project.
   * @returns Whether the membership changed, how many Logins were revoked, and whether every Login was checked.
   */
  deactivate(
    membershipId: string,
    options?: { projectId?: string }
  ): Promise<{ changed: boolean; revokedLogins: number; complete: boolean }>;
}

/** A project setting as provisioning sets it: a name and one string or boolean value. */
export interface StrideForwardSetting {
  readonly name: string;
  readonly valueString?: string;
  readonly valueBoolean?: boolean;
}

export interface StrideForwardPlatform {
  /** True when the request's login is in a super-admin project (the platform credential). */
  isSuperAdmin(): boolean;
  /**
   * The project carrying `identifier`, or a new one made by Medplum's own `createProject` (default access policies and
   * client) and then given the identifier. Serialized per identifier across nodes (an advisory lock), so concurrent
   * calls make one project. A crash between Medplum's create and the identifier write leaves an empty project with no
   * identifier and no members; the next call makes another (orphans are listed by the provisioning reconcile).
   */
  findOrCreateProject(
    name: string,
    identifier: { system: string; value: string }
  ): Promise<{ projectId: string; created: boolean }>;
  /**
   * Sets settings on a project by name. `keepExisting` leaves a setting that already has a value (a practice's mode is
   * never reset by a resumed run); otherwise the value is replaced. `checkReferencesOnWrite`, when given, is set.
   * Written with If-Match, so a concurrent change is refused rather than lost.
   */
  setProjectSettings(
    projectId: string,
    settings: readonly StrideForwardSetting[],
    options?: { keepExisting?: boolean; checkReferencesOnWrite?: boolean }
  ): Promise<void>;
  /**
   * The project's admin for `email`: an existing membership of that user in the project is returned as it is; otherwise
   * Medplum's own invite makes a Practitioner admin, without sending any email (pre-live practices contact no one).
   */
  inviteAdmin(
    projectId: string,
    person: { firstName: string; lastName: string; email: string }
  ): Promise<{ membershipId: string; created: boolean }>;
}

/** One of the signed-in user's memberships: only what the switcher needs from another project. */
export interface StrideForwardUserEnterprise {
  readonly projectId: string;
  readonly projectName: string;
  readonly membershipId: string;
  /** The membership profile's resource type (Practitioner, Patient, RelatedPerson, ...). */
  readonly profileType: string;
}

const QUEUE_NAME = /^sf-[a-z0-9]+(-[a-z0-9]+)*$/;
const ENTERPRISE_ID = /^[A-Za-z0-9-]{1,64}$/;
/** A caller's job id: no ':' (BullMQ refuses it) and no '_' run that could be mistaken for the separator. */
const JOB_ID = /^[A-Za-z0-9.-]{1,128}$/;
/** Separates enterprise and job id; enterprise ids cannot contain '_', so the first '__' always splits them. */
const JOB_ID_SEPARATOR = '__';

/**
 * Installs a queue's repeating job under a stable scheduler id (re-registration replaces it). Exported for tests.
 * @param queue - The queue.
 * @param name - The queue name; the job name and the scheduler id derive from it.
 * @param everyMs - The interval.
 */
export async function installScheduler(
  queue: Pick<Queue, 'upsertJobScheduler'>,
  name: string,
  everyMs: number
): Promise<void> {
  await queue.upsertJobScheduler(`${name}:every`, { every: everyMs }, { name, data: {} });
}

/** At most this many stack frames are logged for a failed job. */
const MAX_LOGGED_FRAMES = 15;

/** One V8 stack frame that is only a code location: an optional function name, then a path, line and column. */
const STACK_FRAME =
  /^at (?:async )?(?:(?:new )?[A-Za-z0-9_$.<>[\] ]{1,200} \()?(?:file:\/\/|node:)?[A-Za-z0-9_@./+-]{1,250}:\d+:\d+\)?$/;

/**
 * The code locations of an error's stack, never its message (free text that can carry PHI; security §9 logs an
 * allow-list of fields). V8 writes the message first, so everything up to its end is cut by its exact text; a message
 * that is no longer in the stack (changed after the stack was formatted) yields no frames. Of the rest, only lines shaped as a code
 * location are kept.
 * @param err - The error.
 * @returns The frames, bounded, or undefined when there are none.
 */
function stackFrames(err: unknown): string[] | undefined {
  if (!(err instanceof Error) || typeof err.stack !== 'string') {
    return undefined;
  }
  const message = typeof err.message === 'string' ? err.message : '';
  let rest = err.stack;
  if (message) {
    const at = rest.indexOf(message);
    if (at < 0) {
      return undefined;
    }
    rest = rest.slice(at + message.length);
  } else {
    rest = rest.slice(rest.indexOf('\n') + 1);
  }
  const frames = rest
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => STACK_FRAME.test(line))
    .slice(0, MAX_LOGGED_FRAMES);
  return frames.length > 0 ? frames : undefined;
}

/**
 * An error's class name, or the type of a thrown non-error.
 * @param err - What was thrown.
 * @returns The name.
 */
function errorTypeOf(err: unknown): string {
  return err instanceof Error ? err.name : typeof err;
}

/**
 * Logs every failed run of a StrideForward queue's job, and the worker's own errors, at error level. BullMQ otherwise
 * only moves a failed job to `bull:<queue>:failed` in Redis. Logged: queue, job name and id, the enterprise of a tenant
 * job, attempts made and allowed, whether no retry is left, the error's class, its SQLSTATE or OperationOutcome issue
 * code when it has one, and its stack frames. Never the job data or the error message (both can carry PHI). Exported
 * for tests.
 * @param worker - The queue's worker.
 * @param name - The queue name.
 */
export function logJobFailures(worker: Pick<Worker, 'on'>, name: string): void {
  worker.on('failed', (job, err) => {
    const unrecoverable = err instanceof UnrecoverableError || err?.name === 'UnrecoverableError';
    // BullMQ counts the failed attempt before it emits 'failed'.
    const attemptsMade = job?.attemptsMade;
    const maxAttempts = job?.opts?.attempts ?? 1;
    const envelope = (job?.data ?? {}) as { enterpriseId?: unknown };
    const enterpriseId =
      typeof envelope.enterpriseId === 'string' && ENTERPRISE_ID.test(envelope.enterpriseId)
        ? envelope.enterpriseId
        : undefined;
    const sqlState = postgresErrorCode(err);
    const outcomeCode = err instanceof medplumCore.OperationOutcomeError ? err.outcome.issue?.[0]?.code : undefined;
    getLogger().error('StrideForward job failed', {
      queue: name,
      jobName: job?.name,
      jobId: job?.id,
      ...(enterpriseId ? { enterpriseId } : {}),
      attemptsMade,
      maxAttempts,
      final: unrecoverable || attemptsMade === undefined || attemptsMade >= maxAttempts,
      errorType: unrecoverable ? 'UnrecoverableError' : errorTypeOf(err),
      ...(sqlState ? { sqlState } : {}),
      ...(outcomeCode ? { outcomeCode } : {}),
      stack: stackFrames(err),
    });
  });
  worker.on('error', (err) => {
    const sqlState = postgresErrorCode(err);
    getLogger().error('StrideForward job worker error', {
      queue: name,
      errorType: errorTypeOf(err),
      ...(sqlState ? { sqlState } : {}),
      stack: stackFrames(err),
    });
  });
}

const jobObservers: ((run: StrideForwardJobRun) => void | Promise<void>)[] = [];

function notifyObservers(run: StrideForwardJobRun): void {
  for (const listener of jobObservers) {
    const report = (err: unknown): void =>
      getLogger().warn('StrideForward job observer failed', { queue: run.queue, errorType: (err as Error)?.name });
    try {
      Promise.resolve(listener(run)).catch(report);
    } catch (err) {
      report(err);
    }
  }
}

const jobs: StrideForwardJobs = {
  observe(listener) {
    jobObservers.push(listener);
  },
  async register(name, scope, handler) {
    if (!QUEUE_NAME.test(name)) {
      throw new Error(`StrideForward queue names must look like sf-<module>-<job>: ${name}`);
    }
    if (queueRegistry.get(name)) {
      throw new Error(`StrideForward queue ${name} is already registered`);
    }
    const everyMs = scope.scope === 'platform' ? scope.everyMs : (scope as { everyMs?: number }).everyMs;
    if (everyMs !== undefined && scope.scope !== 'platform') {
      throw new Error('only platform queues may repeat');
    }
    if (everyMs !== undefined && (!Number.isSafeInteger(everyMs) || everyMs < 1000)) {
      throw new Error('everyMs must be a whole number of milliseconds, at least 1000');
    }
    const config = getConfig();
    const queueOptions = defaultQueueOptions(config);
    const perQueue = (config.workers?.bullmq as Record<string, Partial<MedplumBullmqConfig>> | undefined)?.[name];
    const bullmq: Partial<MedplumBullmqConfig> = { ...config.bullmq, ...perQueue };
    const queue = new Queue(name, queueOptions);
    const enabled = config.workers?.enabled as string[] | undefined;
    const workerEnabled = enabled === undefined || enabled.includes('*') || enabled.includes(name);
    const worker = workerEnabled
      ? new Worker(
          name,
          async (job: { data: unknown; attemptsMade?: number; opts?: { attempts?: number } }) => {
            const startedAt = new Date();
            const attempt = (job.attemptsMade ?? 0) + 1;
            const envelope = (job.data ?? {}) as { enterpriseId?: unknown; data?: unknown };
            const enterpriseId =
              scope.scope === 'tenant' &&
              typeof envelope.enterpriseId === 'string' &&
              ENTERPRISE_ID.test(envelope.enterpriseId)
                ? envelope.enterpriseId
                : undefined;
            const base = { queue: name, ...(enterpriseId ? { enterpriseId } : {}), startedAt, attempt };
            try {
              const data = (envelope.data ?? {}) as Record<string, unknown>;
              if (scope.scope === 'tenant') {
                if (!enterpriseId) {
                  // Never retried: a job without its enterprise cannot be run in any tenant's context.
                  throw new UnrecoverableError('tenant job has no valid enterpriseId');
                }
                await handler({ enterpriseId, data });
              } else {
                await handler({ data });
              }
            } catch (err) {
              // As BullMQ decides: the class, or any error so named (another copy of the package).
              const unrecoverable =
                err instanceof UnrecoverableError || (err instanceof Error && err.name === 'UnrecoverableError');
              let errorName = err instanceof Error ? err.name : 'Error';
              if (unrecoverable) {
                errorName = 'UnrecoverableError';
              }
              notifyObservers({
                ...base,
                finishedAt: new Date(),
                outcome: 'failed',
                final: unrecoverable || attempt >= (job.opts?.attempts ?? 1),
                errorName,
              });
              throw err;
            }
            notifyObservers({ ...base, finishedAt: new Date(), outcome: 'completed', final: true });
          },
          { ...queueOptions, ...bullmq }
        )
      : undefined;
    if (worker) {
      logJobFailures(worker, name);
    }
    queueRegistry.add(name, queue, worker);
    await applyGlobalConcurrency(queue, bullmq);
    if (everyMs !== undefined) {
      await installScheduler(queue, name, everyMs);
    }
    return {
      async add(data, options) {
        let jobId = options?.jobId;
        const envelope: Record<string, unknown> = { data };
        if (scope.scope === 'tenant') {
          const enterpriseId = options?.enterpriseId;
          if (typeof enterpriseId !== 'string' || !ENTERPRISE_ID.test(enterpriseId)) {
            throw new Error('tenant jobs need a valid enterpriseId');
          }
          envelope.enterpriseId = enterpriseId;
          if (jobId !== undefined) {
            if (!JOB_ID.test(jobId)) {
              throw new Error('jobId must be 1-128 letters, digits, dots or hyphens');
            }
            jobId = `${enterpriseId}${JOB_ID_SEPARATOR}${jobId}`;
          }
        } else if (jobId !== undefined && !JOB_ID.test(jobId)) {
          throw new Error('jobId must be 1-128 letters, digits, dots or hyphens');
        }
        await queue.add(name, envelope, { jobId, delay: options?.delayMs });
      },
    };
  },
};

async function setAccounts(
  repo: Repository,
  resourceType: ResourceType,
  id: string,
  accounts: readonly string[],
  propagate: boolean
): Promise<number> {
  const out = await setResourceAccounts(repo, resourceType, id, {
    accounts: accounts.map((reference) => ({ reference })),
    propagate,
  });
  const updated = out.parameter?.find((p) => p.name === 'resourcesUpdated')?.valueInteger;
  if (typeof updated !== 'number') {
    throw new Error('setResourceAccounts returned no resourcesUpdated');
  }
  return updated;
}

function patientCompartmentTypes(): string[] {
  return (getPatientCompartments().resource ?? []).map((r) => r.code as string).filter((code) => code !== 'Binary');
}

/** Upper bound on one user's memberships; more than this is refused rather than silently cut short. */
const MAX_USER_MEMBERSHIPS = 100;

async function userEnterprises(): Promise<StrideForwardUserEnterprise[]> {
  const user = getAuthenticatedContext().membership.user?.reference;
  if (!user?.startsWith('User/')) {
    return [];
  }
  const systemRepo = getGlobalSystemRepo();
  const memberships = await systemRepo.searchResources<ProjectMembership>({
    resourceType: 'ProjectMembership',
    filters: [{ code: 'user', operator: medplumCore.Operator.EQUALS, value: user }],
    count: MAX_USER_MEMBERSHIPS + 1,
  });
  if (memberships.length > MAX_USER_MEMBERSHIPS) {
    throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Too many memberships'));
  }
  const eligible = memberships.filter((m) => m.active !== false && m.project?.reference?.startsWith('Project/'));
  // One search for all distinct projects (Codex reviews of 0f0d277 and 1b52a40): a deleted project is simply not
  // found, so its membership is left out; a failed search fails the call.
  const ids = [...new Set(eligible.map((m) => (m.project?.reference as string).slice('Project/'.length)))];
  const projects =
    ids.length === 0
      ? []
      : await systemRepo.searchResources<Project>({
          resourceType: 'Project',
          filters: [{ code: '_id', operator: medplumCore.Operator.EQUALS, value: ids.join(',') }],
          count: ids.length,
        });
  const byId = new Map(projects.map((p) => [p.id, p]));
  const result: StrideForwardUserEnterprise[] = [];
  for (const m of eligible) {
    const project = byId.get((m.project?.reference as string).slice('Project/'.length));
    if (!project || project.superAdmin) {
      continue;
    }
    result.push({
      projectId: project.id,
      projectName: project.name ?? '',
      membershipId: m.id,
      profileType: m.profile?.reference?.split('/')[0] ?? '',
    });
  }
  return result;
}

const SETTING_NAME = /^[A-Za-z][A-Za-z0-9-]{0,63}$/;
const IDENTIFIER_SYSTEM = /^https:\/\/[A-Za-z0-9.-]+(\/[A-Za-z0-9._-]+)+$/;
const IDENTIFIER_VALUE = /^[A-Za-z0-9._:-]{1,128}$/;
const EMAIL = /^[^\s@]{1,64}@[A-Za-z0-9.-]{1,190}$/;

function requireSuperAdmin(): void {
  if (!platformIsSuperAdmin()) {
    throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
  }
}

function platformIsSuperAdmin(): boolean {
  return getAuthenticatedContext().project.superAdmin === true;
}

function requireProjectId(projectId: string): void {
  if (typeof projectId !== 'string' || !ENTERPRISE_ID.test(projectId)) {
    throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Invalid project id'));
  }
}

async function findOrCreateProject(
  name: string,
  identifier: { system: string; value: string }
): Promise<{ projectId: string; created: boolean }> {
  requireSuperAdmin();
  if (typeof name !== 'string' || name.trim().length === 0 || name.length > 200) {
    throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Invalid project name'));
  }
  if (!IDENTIFIER_SYSTEM.test(identifier?.system ?? '') || !IDENTIFIER_VALUE.test(identifier?.value ?? '')) {
    throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Invalid project identifier'));
  }
  const token = `${identifier.system}|${identifier.value}`;
  const systemRepo = getGlobalSystemRepo();
  const find = (): Promise<WithIdProject | undefined> =>
    systemRepo.searchOne<Project>({
      resourceType: 'Project',
      filters: [{ code: 'identifier', operator: medplumCore.Operator.EQUALS, value: token }],
    });
  // The lock lives on its own connection for the whole find-create-tag sequence; Medplum's create uses others. A
  // waiter never holds a connection while it waits (Codex review of 1b52a40): it tries the lock, and on failure gives
  // its connection back and backs off, a bounded number of times, then reports a conflict.
  const key = `sf-platform-project:${token}`;
  const pool = getDatabasePool(DatabaseMode.WRITER);
  for (let attempt = 0; attempt < LOCK_ATTEMPTS; attempt++) {
    const lock = await pool.connect();
    let held = false;
    try {
      held =
        (await lock.query('SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS ok', [key])).rows[0]?.ok === true;
      if (held) {
        const existing = await find();
        if (existing) {
          return { projectId: existing.id, created: false };
        }
        const { project } = await createProject(name);
        const tagged: Identifier[] = [
          ...(project.identifier ?? []),
          { system: identifier.system, value: identifier.value },
        ];
        await systemRepo.updateResource<Project>({ ...project, identifier: tagged });
        return { projectId: project.id, created: true };
      }
    } finally {
      // Always given back. A connection whose unlock failed may still hold the lock: it is destroyed rather than
      // pooled, which ends its session and so the lock (Codex review of 1888d73).
      let destroy = false;
      if (held) {
        try {
          await lock.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [key]);
        } catch (err) {
          destroy = true;
          getLogger().error('StrideForward platform: advisory unlock failed; connection destroyed', {
            errorType: err instanceof Error ? err.name : typeof err,
          });
        }
      }
      lock.release(destroy);
    }
    await sleep(Math.min(LOCK_BACKOFF_MS * 2 ** attempt, LOCK_BACKOFF_MAX_MS));
  }
  throw new medplumCore.OperationOutcomeError(medplumCore.conflict('Project creation in progress; retry'));
}

/** About 15 s of waiting in all for another node's create of the same project. */
const LOCK_ATTEMPTS = 12;
const LOCK_BACKOFF_MS = 25;
const LOCK_BACKOFF_MAX_MS = 2000;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

type WithIdProject = Project & { id: string };

async function setProjectSettings(
  projectId: string,
  settings: readonly StrideForwardSetting[],
  options: { keepExisting?: boolean; checkReferencesOnWrite?: boolean } = {}
): Promise<void> {
  requireSuperAdmin();
  requireProjectId(projectId);
  for (const s of settings) {
    const values = [s.valueString, s.valueBoolean].filter((v) => v !== undefined);
    if (!SETTING_NAME.test(s.name) || values.length !== 1) {
      throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Invalid project setting'));
    }
  }
  const systemRepo = getGlobalSystemRepo();
  const project = await systemRepo.readResource<Project>('Project', projectId);
  if (project.superAdmin) {
    throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
  }
  const next: ProjectSetting[] = [...(project.setting ?? [])];
  for (const s of settings) {
    const i = next.findIndex((x) => x.name === s.name);
    const value: ProjectSetting =
      s.valueString !== undefined
        ? { name: s.name, valueString: s.valueString }
        : { name: s.name, valueBoolean: s.valueBoolean };
    if (i === -1) {
      next.push(value);
    } else if (!options.keepExisting) {
      next[i] = value;
    }
  }
  const changed =
    JSON.stringify(next) !== JSON.stringify(project.setting ?? []) ||
    (options.checkReferencesOnWrite !== undefined && options.checkReferencesOnWrite !== project.checkReferencesOnWrite);
  if (!changed) {
    return;
  }
  await systemRepo.updateResource<Project>(
    {
      ...project,
      setting: next,
      ...(options.checkReferencesOnWrite !== undefined
        ? { checkReferencesOnWrite: options.checkReferencesOnWrite }
        : {}),
    },
    { ifMatch: project.meta?.versionId }
  );
}

/**
 * @param person - The caller's person fields.
 * @returns The lower-cased email, when every field is valid; otherwise undefined.
 */
function validPerson(person: { firstName: string; lastName: string; email: string } | undefined): string | undefined {
  const email = typeof person?.email === 'string' ? person.email.toLowerCase() : '';
  const name = (v: unknown): boolean => typeof v === 'string' && v.trim().length > 0 && v.length <= 100;
  return EMAIL.test(email) && name(person?.firstName) && name(person?.lastName) ? email : undefined;
}

/**
 * The user's membership in the project for `email`, or a new Practitioner one made by Medplum's invite (no email
 * sent). A concurrent invite of the same person that wins (Medplum refuses a second membership with a conflict) is
 * returned as a repeat would be (Codex review of 1b52a40).
 * @param project - The project.
 * @param email - The lower-cased email.
 * @param request - The rest of the invite.
 * @returns The membership and whether this call made it.
 */
async function findOrInvite(
  project: WithId<Project>,
  email: string,
  request: Omit<Parameters<typeof inviteUser>[0], 'project' | 'email' | 'resourceType' | 'sendEmail'>
): Promise<{ membership: WithId<ProjectMembership>; created: boolean }> {
  const systemRepo = getGlobalSystemRepo();
  const findMembership = (): Promise<WithId<ProjectMembership> | undefined> =>
    systemRepo.searchOne<ProjectMembership>({
      resourceType: 'ProjectMembership',
      filters: [
        { code: 'user:User.email', operator: medplumCore.Operator.EXACT, value: email },
        { code: 'project', operator: medplumCore.Operator.EQUALS, value: `Project/${project.id}` },
      ],
    });
  const existing = await findMembership();
  if (existing) {
    return { membership: existing, created: false };
  }
  try {
    const { membership } = await inviteUser({
      ...request,
      project,
      resourceType: 'Practitioner',
      email,
      sendEmail: false,
    });
    return { membership, created: true };
  } catch (err) {
    if (err instanceof medplumCore.OperationOutcomeError && medplumCore.isConflict(err.outcome)) {
      const winner = await findMembership();
      if (winner) {
        return { membership: winner, created: false };
      }
    }
    throw err;
  }
}

async function inviteAdmin(
  projectId: string,
  person: { firstName: string; lastName: string; email: string }
): Promise<{ membershipId: string; created: boolean }> {
  requireSuperAdmin();
  requireProjectId(projectId);
  const email = validPerson(person);
  if (!email) {
    throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Invalid admin'));
  }
  const project = await getGlobalSystemRepo().readResource<Project>('Project', projectId);
  if (project.superAdmin) {
    throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
  }
  const { membership, created } = await findOrInvite(project, email, {
    firstName: person.firstName,
    lastName: person.lastName,
    admin: true,
  });
  return { membershipId: membership.id, created };
}

const POLICY_REFERENCE = /^AccessPolicy\/[A-Za-z0-9-]{1,64}$/;
const PARAMETER_NAME = /^[A-Za-z][A-Za-z0-9_-]{0,63}$/;
const MAX_ACCESS_ENTRIES = 20;
const MAX_ACCESS_PARAMETERS = 50;

/** Values Medplum splices into the policy's JSON text (buildAccessPolicyResources): no quote, backslash or `%`. */
const PARAMETER_STRING = /^[A-Za-z0-9._:-]{1,128}$/;
const PARAMETER_REFERENCE = /^[A-Z][A-Za-z]{0,63}\/[A-Za-z0-9.-]{1,64}$/;
/**
 * Medplum adds `profile` and `patient` itself (the member's profile). It replaces `%<name>` as text, the caller's
 * parameters first, so a caller's name that is the reserved name or a prefix of it (`profil`) would rewrite Medplum's
 * own placeholder (Codex review of d688063).
 */
const RESERVED_PARAMETERS = ['profile', 'patient'];
const isReservedParameter = (name: string): boolean => RESERVED_PARAMETERS.some((r) => r.startsWith(name));

/**
 * @param access - The caller's access entries.
 * @returns Copies holding only a policy reference and named parameters, each a plain string or a plain reference, or
 * undefined when any entry is malformed. Medplum substitutes parameter values into the policy's JSON as text, so a
 * value that could close a JSON string would rewrite the policy (Codex review of 680a7c5).
 */
function validAccess(access: readonly ProjectMembershipAccess[] | undefined): ProjectMembershipAccess[] | undefined {
  if (!Array.isArray(access) || access.length === 0 || access.length > MAX_ACCESS_ENTRIES) {
    return undefined;
  }
  const out: ProjectMembershipAccess[] = [];
  for (const entry of access) {
    const reference = entry?.policy?.reference;
    const parameters: unknown = entry?.parameter ?? [];
    if (
      typeof reference !== 'string' ||
      !POLICY_REFERENCE.test(reference) ||
      !Array.isArray(parameters) ||
      parameters.length > MAX_ACCESS_PARAMETERS
    ) {
      return undefined;
    }
    const copied: NonNullable<ProjectMembershipAccess['parameter']> = [];
    for (const p of parameters as Record<string, unknown>[]) {
      const name = p?.name;
      if (typeof name !== 'string' || !PARAMETER_NAME.test(name) || isReservedParameter(name)) {
        return undefined;
      }
      const keys = Object.keys(p).filter((k) => k !== 'name');
      const valueString = p.valueString;
      const valueReference = p.valueReference as Record<string, unknown> | undefined;
      if (keys.length === 1 && typeof valueString === 'string' && PARAMETER_STRING.test(valueString)) {
        copied.push({ name, valueString });
      } else if (
        keys.length === 1 &&
        typeof valueReference === 'object' &&
        valueReference !== null &&
        Object.keys(valueReference).length === 1 &&
        typeof valueReference.reference === 'string' &&
        PARAMETER_REFERENCE.test(valueReference.reference)
      ) {
        copied.push({ name, valueReference: { reference: valueReference.reference } });
      } else {
        return undefined;
      }
    }
    out.push({ policy: { reference }, ...(copied.length > 0 ? { parameter: copied } : {}) });
  }
  return out;
}

async function inviteMember(
  person: { firstName: string; lastName: string; email: string },
  access: readonly ProjectMembershipAccess[]
): Promise<{ membershipId: string; profile: string; created: boolean }> {
  const ctx = getAuthenticatedContext();
  if (ctx.project.superAdmin) {
    throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
  }
  const email = validPerson(person);
  const entries = validAccess(access);
  if (!email || !entries) {
    throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Invalid member'));
  }
  // Read fresh: the request's copy of the project may predate a settings change.
  const project = await getGlobalSystemRepo().readResource<Project>('Project', ctx.project.id);
  if (!project.setting?.some((s) => s.name === 'mfaRequired' && s.valueBoolean === true)) {
    throw new medplumCore.OperationOutcomeError(medplumCore.preconditionFailed);
  }
  const { membership, created } = await findOrInvite(project, email, {
    firstName: person.firstName,
    lastName: person.lastName,
    admin: false,
    mfaRequired: true,
    membership: { access: entries, admin: false },
  });
  return { membershipId: membership.id, profile: membership.profile?.reference ?? '', created };
}

const platform: StrideForwardPlatform = {
  isSuperAdmin: platformIsSuperAdmin,
  findOrCreateProject,
  setProjectSettings,
  inviteAdmin,
};

const LOGIN_PAGE = 100;
/** At most this many of the user's Logins in the project are read by one deactivation. */
const LOGIN_SCAN_MAX = 10_000;

async function deactivateMember(
  membershipId: string,
  options: { projectId?: string } = {}
): Promise<{ changed: boolean; revokedLogins: number; complete: boolean }> {
  const request = tryGetRequestContext();
  let projectId: string;
  let callerIsAdmin: boolean;
  if (request instanceof AuthenticatedRequestContext) {
    if (request.project.superAdmin || (options.projectId !== undefined && options.projectId !== request.project.id)) {
      throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
    }
    projectId = request.project.id;
    callerIsAdmin = request.membership.admin === true;
  } else if (request !== undefined) {
    // An unauthenticated request (Medplum makes a plain RequestContext for one) never gets a job's rights.
    throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
  } else {
    // A job (no request context at all): the module retries a deactivation it recorded in an authorised request
    // (admin target checked then).
    requireProjectId(options.projectId ?? '');
    projectId = options.projectId as string;
    const project = await getGlobalSystemRepo().readResource<Project>('Project', projectId);
    if (project.superAdmin) {
      throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
    }
    callerIsAdmin = true;
  }
  if (typeof membershipId !== 'string' || !ENTERPRISE_ID.test(membershipId)) {
    throw new medplumCore.OperationOutcomeError(medplumCore.badRequest('Invalid membership id'));
  }
  const systemRepo = getGlobalSystemRepo();
  let changed = false;
  let membership: WithId<ProjectMembership> | undefined;
  for (let attempt = 1; ; attempt++) {
    try {
      membership = await systemRepo.readResource<ProjectMembership>('ProjectMembership', membershipId);
    } catch (err) {
      if (err instanceof medplumCore.OperationOutcomeError && medplumCore.isNotFound(err.outcome)) {
        throw new medplumCore.OperationOutcomeError(medplumCore.notFound);
      }
      throw err;
    }
    if (membership.project?.reference !== `Project/${projectId}`) {
      throw new medplumCore.OperationOutcomeError(medplumCore.notFound); // no hint that it exists elsewhere
    }
    if (membership.admin === true && !callerIsAdmin) {
      throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
    }
    if (membership.active === false) {
      break;
    }
    try {
      membership = await systemRepo.updateResource<ProjectMembership>(
        { ...membership, active: false },
        { ifMatch: membership.meta?.versionId }
      );
      changed = true;
      break;
    } catch (err) {
      const lost =
        err instanceof medplumCore.OperationOutcomeError && err.outcome.id === medplumCore.preconditionFailed.id;
      if (!lost || attempt >= 5) {
        throw err;
      }
    }
  }
  // Logins carry their membership but have no search parameter for it, nor for `revoked`: the user's Logins in this
  // project are read oldest first by `_lastUpdated` (keyset, so the scan always moves on; a Login revoked here gets a
  // new `_lastUpdated` and is met again, already seen) and those made with this membership are revoked. The scan is
  // bounded; `complete` says whether it reached the end (Codex review of d688063).
  let revokedLogins = 0;
  let complete = true;
  const user = membership.user?.reference;
  if (user) {
    complete = false;
    const seen = new Set<string>();
    let cursor: string | undefined;
    while (seen.size < LOGIN_SCAN_MAX) {
      const page = await systemRepo.searchResources<Login>({
        resourceType: 'Login',
        filters: [
          { code: 'user', operator: medplumCore.Operator.EQUALS, value: user },
          { code: 'project', operator: medplumCore.Operator.EQUALS, value: `Project/${projectId}` },
          ...(cursor
            ? [{ code: '_lastUpdated', operator: medplumCore.Operator.GREATER_THAN_OR_EQUALS, value: cursor }]
            : []),
        ],
        sortRules: [{ code: '_lastUpdated' }],
        count: LOGIN_PAGE,
      });
      let fresh = 0;
      for (const login of page) {
        if (seen.has(login.id)) {
          continue;
        }
        seen.add(login.id);
        fresh++;
        if (login.membership?.reference === `ProjectMembership/${membershipId}` && login.revoked !== true) {
          await systemRepo.updateResource<Login>({ ...login, revoked: true });
          revokedLogins++;
        }
      }
      if (page.length < LOGIN_PAGE) {
        complete = true;
        break;
      }
      const last = page[page.length - 1].meta?.lastUpdated;
      if (!last || (fresh === 0 && last === cursor)) {
        break; // a full page of one instant already seen: cannot move on
      }
      cursor = last;
    }
  }
  if (!complete) {
    getLogger().warn('StrideForward members: Login revocation incomplete', { revokedLogins });
  }
  return { changed, revokedLogins, complete };
}

const members: StrideForwardMembers = { invite: inviteMember, deactivate: deactivateMember };

async function projectSystemRepo(projectId: string): Promise<Repository> {
  const project = await getGlobalSystemRepo().readResource<Project>('Project', projectId);
  return new Repository({
    routing: { kind: 'project-shard', shardId: PLACEHOLDER_SHARD_ID },
    projects: [project],
    author: { reference: 'system' },
    superAdmin: false,
    projectAdmin: true,
    strictMode: true,
    extendedMode: true,
    checkReferencesOnWrite: project.checkReferencesOnWrite,
  });
}

export async function registerStrideForwardModules(apiRouter: Router): Promise<void> {
  const entries = (process.env.SF_MODULES ?? '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  for (const entry of entries) {
    const mod = (await import(entry)) as { name?: string; register: (host: StrideForwardHost) => Promise<void> | void };
    const name = mod.name ?? entry.replace(/^.*\//, '').replace(/\.[^.]+$/, '');
    const router = createRouter();
    router.use(authenticateRequest);
    await mod.register({
      router,
      getAuthenticatedContext,
      repoAccess,
      DatabaseMode,
      getDatabasePool,
      sendOutcome,
      withTransaction: moduleTransaction,
      getLogger,
      core: medplumCore,
      jobs,
      systemRepo: projectSystemRepo,
      setAccounts,
      patientCompartmentTypes,
      userEnterprises,
      platform,
      members,
    });
    router.use(moduleErrorBoundary(name));
    apiRouter.use(`/sf/${name}/`, router);
    getLogger().info('StrideForward module registered', { name, entry });
  }
}

/**
 * Every error a module route throws or rejects with leaves as an OperationOutcome (architecture standards §2.5).
 * Intentional outcomes (OperationOutcomeError) pass through unchanged; anything else is logged (type and request
 * context only, never the message) and returned as a generic server error, so internal messages never reach the
 * client or the logs.
 * @param name - The module name, for the log entry.
 * @returns Express error middleware for the module's router.
 */
function moduleErrorBoundary(name: string) {
  return (err: unknown, _req: Request, res: Response, next: NextFunction): void => {
    if (res.headersSent) {
      next(err);
      return;
    }
    if (err instanceof medplumCore.OperationOutcomeError) {
      sendOutcome(res, err.outcome);
      return;
    }
    // Log the error's type only: messages can carry PHI (security §9). The request ids come from the request logger.
    getLogger().error('StrideForward module error', {
      module: name,
      errorType: err instanceof Error ? err.name : typeof err,
    });
    sendOutcome(res, medplumCore.serverError(new Error('Internal server error')));
  };
}

/**
 * Repository.withTransaction for modules. Medplum's normalizeDatabaseError copies a Postgres error's message into
 * the OperationOutcome it returns and does not keep the original error, so raw database errors from module SQL are
 * replaced here, inside the transaction, before Medplum sees them. A serialization failure becomes a conflict that keeps
 * its 40001 coding, so Medplum retries the transaction; a duplicate key becomes a 409; a row-security or privilege
 * refusal (42501) a 403; anything else a 500. The
 * transaction still rolls back because the callback still throws. Only the SQLSTATE is logged.
 * @param repo - The caller's repository (ctx.repo).
 * @param callback - The transactional work.
 * @param options - Medplum transaction options (resource types, source label).
 * @returns The callback's result.
 */
async function moduleTransaction<T>(
  repo: Repository,
  callback: (tx: Repository) => Promise<T>,
  options: TransactionSqlOptions
): Promise<T> {
  return repo.withTransaction(async (tx) => {
    try {
      const result = await callback(tx);
      // Check deferred constraints now, inside this catch, instead of at COMMIT (where Medplum would wrap the error
      // with its database message). Afterwards only Medplum's own commit work remains.
      // Uses the transaction's own resource types: Medplum routes every SQL call to a shard by them.
      await tx
        .getDatabaseClient(repoAccess.sqlWrite(options.resourceTypes, { source: 'sf-hook.checkDeferred' }))
        .query('SET CONSTRAINTS ALL IMMEDIATE');
      return result;
    } catch (err) {
      const sqlState = postgresErrorCode(err);
      if (!sqlState) {
        throw err;
      }
      // Log the SQLSTATE and the call site only: Postgres messages can repeat input values (PHI).
      getLogger().error('StrideForward module database error', { source: options.source, sqlState });
      if (sqlState === '40001') {
        // Keep the SQLSTATE coding so Medplum's isRetryableTransactionError retries the whole transaction.
        throw new medplumCore.OperationOutcomeError(medplumCore.conflict('Concurrent update; retrying', sqlState));
      }
      if (sqlState === '42501') {
        // A row-security or privilege refusal: the caller may not touch that row (multi-tenancy doc 12 §3).
        throw new medplumCore.OperationOutcomeError(medplumCore.forbidden);
      }
      throw new medplumCore.OperationOutcomeError(
        sqlState === '23505'
          ? medplumCore.conflict('The record already exists')
          : medplumCore.serverError(new Error('Internal server error'))
      );
    }
  }, options);
}

/**
 * @param err - Any thrown value.
 * @returns The Postgres SQLSTATE when the error came from node-postgres (a five-character `code`), else undefined.
 */
function postgresErrorCode(err: unknown): string | undefined {
  const code = (err as { code?: unknown } | undefined)?.code;
  return typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code) ? code : undefined;
}
