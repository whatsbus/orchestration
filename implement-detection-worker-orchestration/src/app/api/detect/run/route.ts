/**
 * POST /api/detect/run
 *
 * Manually triggers the Detection Worker for the authenticated shop.
 *
 * This endpoint is a thin transport-layer wrapper: it resolves *which* shop
 * to run detection for (session cookie or server-to-server secret) and then
 * delegates all orchestration to the Detection Worker
 * (src/core/detection/worker.ts), which loads synced data, runs the
 * Detection Engine, and persists findings/evidence. No detection or
 * persistence logic lives in this route.
 *
 * Authorization:
 *   - Session cookie (merchant-facing) OR
 *   - X-Sync-Secret header (server-to-server / cron)
 *
 * Request body (optional JSON):
 *   { "shopId": "uuid", "detectorTypes": ["refund_leak"] }
 *
 * Response:
 *   200 { ok: true, run: DetectionWorkerSummary (serialized) }
 *   401 { error: "..." }
 *   404 { error: "..." }
 *   400 { error: "..." }
 */

import { NextRequest, NextResponse } from "next/server";
import { getSessionShop } from "@/lib/shopify/session";
import { db } from "@/db";
import { shops } from "@/db/schema";
import { eq } from "drizzle-orm";
import { runDetectionWorker } from "@/core/detection/worker";
import type { DetectorType } from "@/core/detection/types";

export const dynamic = "force-dynamic";

const SYNC_SECRET = process.env.SYNC_SECRET;

export async function POST(request: NextRequest): Promise<NextResponse> {
  // ── Authorization ──────────────────────────────────────────────────────────

  const authHeader = request.headers.get("x-sync-secret");
  const isServerCall = SYNC_SECRET && authHeader === SYNC_SECRET;

  let shopId: string;
  let shopDomain: string;
  let currency: string;
  let requestedDetectorTypes: DetectorType[] | undefined;

  if (isServerCall) {
    // Server-to-server: shopId must be in the request body
    let body: { shopId?: string; detectorTypes?: DetectorType[] } = {};
    try {
      body = (await request.json()) as {
        shopId?: string;
        detectorTypes?: DetectorType[];
      };
    } catch {
      // no body
    }

    if (!body.shopId) {
      return NextResponse.json(
        { error: "shopId is required for server-to-server calls" },
        { status: 400 },
      );
    }

    const [shop] = await db
      .select()
      .from(shops)
      .where(eq(shops.id, body.shopId))
      .limit(1);

    if (!shop || !shop.isActive) {
      return NextResponse.json(
        { error: "Shop not found or not active" },
        { status: 404 },
      );
    }

    shopId = shop.id;
    shopDomain = shop.myshopifyDomain;
    currency = shop.currency;
    requestedDetectorTypes = body.detectorTypes;
  } else {
    // Session-based
    const sessionData = await getSessionShop();

    if (!sessionData) {
      // Development fallback: use first shop in DB
      const [firstShop] = await db.select().from(shops).limit(1);
      if (!firstShop) {
        return NextResponse.json({ error: "Unauthorized" }, { status: 401 });
      }
      shopId = firstShop.id;
      shopDomain = firstShop.myshopifyDomain;
      currency = firstShop.currency;
    } else {
      const [shop] = await db
        .select()
        .from(shops)
        .where(eq(shops.id, sessionData.shopId))
        .limit(1);

      if (!shop) {
        return NextResponse.json({ error: "Shop not found" }, { status: 404 });
      }

      shopId = shop.id;
      shopDomain = shop.myshopifyDomain;
      currency = shop.currency;
    }

    // Parse optional body for session callers too
    try {
      const body = (await request.json()) as {
        detectorTypes?: DetectorType[];
      };
      requestedDetectorTypes = body.detectorTypes;
    } catch {
      // no body or not JSON
    }
  }

  // ── Delegate to the Detection Worker ────────────────────────────────────────

  const summary = await runDetectionWorker(shopId, shopDomain, currency, {
    triggeredBy: isServerCall ? "server" : "manual",
    detectorTypes: requestedDetectorTypes,
  });

  // ── Response ───────────────────────────────────────────────────────────────

  return NextResponse.json({
    ok: true,
    run: {
      shopId: summary.shopId,
      shopDomain: summary.shopDomain,
      triggeredBy: summary.triggeredBy,
      startedAt: summary.startedAt.toISOString(),
      completedAt: summary.completedAt.toISOString(),
      durationMs: summary.durationMs,
      hasErrors: summary.hasErrors,
      fatalError: summary.fatalError,
      detectors: summary.detectors.map((d) => ({
        detectorType: d.detectorType,
        status: d.status,
        anomaliesFound: d.anomaliesFound,
        message: d.message,
        durationMs: d.durationMs,
        findingsInserted: d.findingsInserted,
        findingsUpdated: d.findingsUpdated,
        evidenceRows: d.evidenceRows,
        persistError: d.persistError,
      })),
      totals: summary.totals,
    },
  });
}
