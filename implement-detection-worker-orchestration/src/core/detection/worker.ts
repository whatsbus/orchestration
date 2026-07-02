/**
 * Detection Worker
 *
 * Orchestration layer that runs the detection pipeline end-to-end for one
 * shop: loads synchronized Shopify data, executes every registered
 * detector through the existing Detection Engine, and persists any
 * findings/evidence produced — reusing the existing Findings Repository,
 * Finding Payload types, and fingerprint-based duplicate prevention.
 *
 * This module intentionally contains ZERO detection business logic:
 * - It never decides what counts as an anomaly (detectors own that).
 * - It never computes severities, fingerprints, or root causes
 *   (each detector's finding-payload builder owns that).
 * - It never implements duplicate prevention itself — it defers entirely
 *   to persistFindings() in findings-repository.ts, which already owns the
 *   (shopId, detectorType, fingerprint) upsert strategy.
 *
 * The worker is simply the wiring between three existing layers:
 *
 *   data loaders  →  DetectionEngine (registry-driven)  →  persistFindings
 *
 * Callers (in order of introduction so far):
 *   - src/lib/sync/sync-coordinator.ts — runs this automatically after a
 *     successful full or incremental Shopify sync.
 *   - src/app/api/detect/run/route.ts — exposes a manual trigger for the
 *     merchant UI / server-to-server calls.
 *
 * Adding a scheduler, queue, or webhook trigger in the future only requires
 * calling runDetectionWorker() from the new trigger — this file never needs
 * to change (mirrors the extension strategy documented in engine.ts).
 *
 * Contract: runDetectionWorker() NEVER throws.
 * - Per-detector failures are already isolated by DetectionEngine.run().
 * - Per-detector persistence failures are isolated here so one detector's
 *   DB error never blocks findings from other detectors being saved.
 * - Any unexpected failure (e.g. data loading blows up) is caught and
 *   reported inside the returned DetectionWorkerSummary instead of being
 *   thrown, so a fire-and-forget caller (like the sync pipeline) can never
 *   be crashed by a detection failure.
 */

import { DetectionEngine } from "./engine";
import { defaultRegistry } from "./registry";
import { setupDetectors } from "./setup";
import { loadRefundData } from "./refund-data-loader";
import { loadShippingData } from "./shipping-data-loader";
import { persistFindings } from "./findings-repository";
import type { FindingCandidate } from "./finding-payload";
import type {
  DetectorType,
  DetectorResultStatus,
  EngineRunOptions,
} from "./types";

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/** Where a detection run was triggered from — for logging & auditing only. */
export type DetectionWorkerTrigger =
  | "sync-full"
  | "sync-incremental"
  | "manual"
  | "server";

/** Per-detector outcome, including what was persisted for it. */
export interface DetectorExecutionSummary {
  readonly detectorType: DetectorType;
  readonly status: DetectorResultStatus;
  readonly anomaliesFound: boolean;
  readonly message: string;
  readonly durationMs: number;
  readonly findingsInserted: number;
  readonly findingsUpdated: number;
  readonly evidenceRows: number;
  /** Set if persisting THIS detector's findings failed. Run continues regardless. */
  readonly persistError?: string;
}

/** The execution summary produced by a single Detection Worker run. */
export interface DetectionWorkerSummary {
  readonly shopId: string;
  readonly shopDomain: string;
  readonly triggeredBy: DetectionWorkerTrigger;
  readonly startedAt: Date;
  readonly completedAt: Date;
  readonly durationMs: number;
  readonly detectors: readonly DetectorExecutionSummary[];
  readonly totals: {
    readonly detectorsRun: number;
    readonly detectorsWithAnomalies: number;
    readonly detectorsWithErrors: number;
    readonly findingsInserted: number;
    readonly findingsUpdated: number;
    readonly evidenceRows: number;
  };
  /** True if any detector errored OR any detector's persistence step failed. */
  readonly hasErrors: boolean;
  /** Set only when the worker itself failed before/outside per-detector handling. */
  readonly fatalError?: string;
}

export interface RunDetectionWorkerOptions {
  /** Where this run was triggered from (logging/auditing only). Defaults to "manual". */
  readonly triggeredBy?: DetectionWorkerTrigger;
  /** Optional subset of detector types to run. Omit to run everything registered. */
  readonly detectorTypes?: readonly DetectorType[];
}

// ---------------------------------------------------------------------------
// Payload narrowing helper
//
// Every detector's payload (RefundLeakPayload, ShippingLeakPayload, and any
// future detector's payload) shares the same shape: `{ findings: FindingCandidate[] }`.
// Narrowing on that common shape — instead of switching on `detectorType` —
// lets the worker persist findings for ANY detector without hardcoding
// per-detector branches. This keeps the registry's "add a detector without
// touching orchestration" promise intact at the worker layer too.
// ---------------------------------------------------------------------------

function extractFindingCandidates(payload: unknown): FindingCandidate[] | null {
  if (!payload || typeof payload !== "object") return null;
  const holder = payload as { findings?: unknown };
  if (!Array.isArray(holder.findings)) return null;
  return holder.findings as FindingCandidate[];
}

// ---------------------------------------------------------------------------
// Detection Worker
// ---------------------------------------------------------------------------

/**
 * Run the full detection pipeline for one shop.
 *
 * Steps:
 *   1. Ensure detectors are registered on the default registry (idempotent).
 *   2. Load the pre-synced data snapshots the detectors need.
 *   3. Invoke the Detection Engine — it runs every registered detector
 *      (or the requested subset) and isolates per-detector exceptions.
 *   4. For every detector that produced anomalies, persist its findings +
 *      evidence via the existing Findings Repository (fingerprint-based
 *      duplicate prevention lives there, untouched). A persistence error
 *      for one detector does not block persistence for the others.
 *   5. Log status throughout and return a structured execution summary.
 *
 * @param shopId      Internal UUID of the shop
 * @param shopDomain  myshopify.com domain (used for logging only)
 * @param currency    ISO-4217 currency code the shop reports in
 * @param options     Trigger label + optional detector filter
 */
export async function runDetectionWorker(
  shopId: string,
  shopDomain: string,
  currency: string,
  options: RunDetectionWorkerOptions = {},
): Promise<DetectionWorkerSummary> {
  const triggeredBy = options.triggeredBy ?? "manual";
  const startedAt = new Date();
  const detectors: DetectorExecutionSummary[] = [];

  console.log(
    `[DetectionWorker][${shopDomain}] Starting run (triggeredBy=${triggeredBy})`,
  );

  try {
    // ── 1. Ensure detectors are registered ──────────────────────────────────
    setupDetectors();
    const engine = new DetectionEngine(defaultRegistry);

    // ── 2. Load data required by the registered detectors ───────────────────
    console.log(`[DetectionWorker][${shopDomain}] Loading detector data`);
    const [refundData, shippingData] = await Promise.all([
      loadRefundData(shopId),
      loadShippingData(shopId),
    ]);
    console.log(
      `[DetectionWorker][${shopDomain}] Loaded ${refundData.refunds.length} refund(s), ` +
        `${shippingData.orders.length} shipping order(s)`,
    );

    // ── 3. Invoke the existing Detection Engine ──────────────────────────────
    const engineOptions: EngineRunOptions = {
      detectorTypes: options.detectorTypes,
      meta: {
        refundData,
        shippingData,
        triggeredBy,
      },
    };

    const run = await engine.run(shopId, shopDomain, currency, engineOptions);

    // ── 4. Persist findings + evidence for each detector result ─────────────
    for (const result of run.results) {
      let findingsInserted = 0;
      let findingsUpdated = 0;
      let evidenceRows = 0;
      let persistError: string | undefined;

      const candidates =
        result.status === "ok" && result.anomaliesFound
          ? extractFindingCandidates(result.payload)
          : null;

      if (candidates && candidates.length > 0) {
        try {
          // Reuses the Findings Repository — which owns the Finding Payload
          // Builder's output shape and the fingerprint-based duplicate
          // prevention (upsert by shopId + detectorType + fingerprint).
          const persisted = await persistFindings(
            shopId,
            result.detectorType,
            candidates,
          );
          findingsInserted = persisted.inserted;
          findingsUpdated = persisted.updated;
          evidenceRows = persisted.evidenceRows;

          console.log(
            `[DetectionWorker][${shopDomain}] Persisted "${result.detectorType}": ` +
              `${findingsInserted} inserted, ${findingsUpdated} updated, ` +
              `${evidenceRows} evidence row(s)`,
          );
        } catch (error) {
          // Continue running even if persistence for THIS detector fails.
          persistError = error instanceof Error ? error.message : String(error);
          console.error(
            `[DetectionWorker][${shopDomain}] Failed to persist findings for ` +
              `"${result.detectorType}":`,
            persistError,
          );
        }
      }

      detectors.push({
        detectorType: result.detectorType,
        status: result.status,
        anomaliesFound: result.anomaliesFound,
        message: result.message,
        durationMs: result.durationMs,
        findingsInserted,
        findingsUpdated,
        evidenceRows,
        persistError,
      });
    }

    // ── 5. Aggregate + log the execution summary ─────────────────────────────
    const completedAt = new Date();
    const totals = {
      detectorsRun: detectors.length,
      detectorsWithAnomalies: detectors.filter((d) => d.anomaliesFound).length,
      detectorsWithErrors: detectors.filter(
        (d) => d.status === "error" || !!d.persistError,
      ).length,
      findingsInserted: detectors.reduce((sum, d) => sum + d.findingsInserted, 0),
      findingsUpdated: detectors.reduce((sum, d) => sum + d.findingsUpdated, 0),
      evidenceRows: detectors.reduce((sum, d) => sum + d.evidenceRows, 0),
    };
    const hasErrors = totals.detectorsWithErrors > 0;

    console.log(
      `[DetectionWorker][${shopDomain}] Run complete in ` +
        `${completedAt.getTime() - startedAt.getTime()}ms — ` +
        `${totals.detectorsRun} detector(s), ${totals.detectorsWithAnomalies} with anomalies, ` +
        `${totals.findingsInserted} inserted, ${totals.findingsUpdated} updated, ` +
        `${totals.evidenceRows} evidence row(s), hasErrors=${hasErrors}`,
    );

    return {
      shopId,
      shopDomain,
      triggeredBy,
      startedAt,
      completedAt,
      durationMs: completedAt.getTime() - startedAt.getTime(),
      detectors,
      totals,
      hasErrors,
    };
  } catch (error) {
    // Safety net: a failure loading data or invoking the engine itself
    // (NOT an individual detector — the engine already isolates those)
    // must never propagate to the caller (e.g. the sync pipeline).
    const message = error instanceof Error ? error.message : String(error);
    const completedAt = new Date();

    console.error(
      `[DetectionWorker][${shopDomain}] Run failed unexpectedly:`,
      message,
    );

    return {
      shopId,
      shopDomain,
      triggeredBy,
      startedAt,
      completedAt,
      durationMs: completedAt.getTime() - startedAt.getTime(),
      detectors,
      totals: {
        detectorsRun: detectors.length,
        detectorsWithAnomalies: 0,
        detectorsWithErrors: Math.max(detectors.length, 1),
        findingsInserted: 0,
        findingsUpdated: 0,
        evidenceRows: 0,
      },
      hasErrors: true,
      fatalError: message,
    };
  }
}
