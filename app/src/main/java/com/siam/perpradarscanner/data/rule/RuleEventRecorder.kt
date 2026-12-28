package com.siam.perpradarscanner.data.rule

import android.content.Context
import com.siam.perpradarscanner.data.model.ScannerRowState
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.serialization.Serializable
import java.io.File
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.abs

@Serializable
data class RecordedScanPoint(
    val timestampMs: Long,
    val livePrice: Double,
    val struct: Int,
    val tact: Int,
    val inv: Int,
    val crowd: Int,
    val trade: Int,
    val oiDeltaPct: Double,
    val oi20bPct: Double,
    val effortRatio: Double,
    val volScale: Double,
    val change24hPct: Double,
    val confirmedStage: String,
    val oiRegime: String,
    val flowRegime: String,
    val bearSubStage: String = ""
) {
    companion object {
        fun fromRow(row: ScannerRowState): RecordedScanPoint = RecordedScanPoint(
            timestampMs = row.updatedAtMs,
            livePrice = row.livePrice,
            struct = row.card8.structuralDirectionScore,
            tact = row.card8.tacticalDirectionScore,
            inv = row.card8.inventoryScore,
            crowd = row.card8.crowdingRiskScore,
            trade = row.card8.tradeabilityScore,
            oiDeltaPct = row.card6.oiDeltaPercent,
            oi20bPct = row.card6.oiDelta20Pct,
            effortRatio = row.card7.debugState.effortRatio,
            volScale = row.valtState.volScaleFactor,
            change24hPct = row.priceChange24hPct,
            confirmedStage = row.confirmedStage,
            oiRegime = row.card6.activeRegime,
            flowRegime = row.card7.activeRegime,
            bearSubStage = row.confirmedBearSubStage.name
        )
    }
}

@Serializable
data class RecordedRuleEvent(
    val id: String,
    val ruleId: String,
    val ruleName: String,
    val tag: String,
    val symbol: String,
    val timeframe: String,
    val triggeredAtMs: Long,
    val matchedConditionsSummary: List<String> = emptyList(),
    val historyPoints: List<RecordedScanPoint> = emptyList(),
    val postTriggerPoints: List<RecordedScanPoint> = emptyList()
)

@Serializable
data class TrackedOutcomeEvent(
    val id: String,
    val ruleId: String,
    val ruleName: String,
    val tag: String,
    val symbol: String,
    val timeframe: String,
    val triggeredAtMs: Long,
    val entryPrice: Double,
    val trackOutcomeMinutes: Int,
    val targetAtMs: Long,
    val triggerFeatures: RecordedScanPoint,
    val expectedSide: String? = null,
    val flowRegime: String = "",
    val resolvedPrice: Double? = null,
    val forwardReturnPct: Double? = null,
    val resolvedAtMs: Long? = null,
    val isResolved: Boolean = false,
    val preTriggerPoints: List<RecordedScanPoint> = emptyList(),
    val postTriggerPoints: List<RecordedScanPoint> = emptyList(),
    val maxFavorableExcursionPct: Double? = null,
    val maxAdverseExcursionPct: Double? = null
) {
    val effectiveReturnPct: Double?
        get() = forwardReturnPct?.let {
            if (expectedSide.equals("SHORT", ignoreCase = true)) -it else it
        }
}

data class OutcomeScanStep(
    val scanLabel: String,
    val scanOffset: Int,
    val scanPhase: String,
    val point: RecordedScanPoint
)

data class OutcomeTrajectory(
    val outcomeId: String,
    val matchedEventId: String?,
    val historySource: String,
    val preTriggerPoints: List<RecordedScanPoint>,
    val postTriggerPoints: List<RecordedScanPoint>,
    val steps: List<OutcomeScanStep>
) {
    val allPoints: List<RecordedScanPoint>
        get() = steps.map { it.point }

    val triggerIndex: Int
        get() = (preTriggerPoints.size - 1).coerceAtLeast(0)
}

@Serializable
private data class RuleEventsArchive(
    val recordedEvents: List<RecordedRuleEvent> = emptyList(),
    val trackedOutcomes: List<TrackedOutcomeEvent> = emptyList()
)

class RuleEventRecorder(private val storageFile: File) {

    constructor(context: Context) : this(File(context.filesDir, FILE_NAME))

    private val lock = Any()
    private val idCounter = AtomicLong(1L)
    private val pendingSymbolTargets = ConcurrentHashMap<String, Long>()

    private val _recordedEvents = MutableStateFlow<List<RecordedRuleEvent>>(emptyList())
    val recordedEvents: StateFlow<List<RecordedRuleEvent>> = _recordedEvents.asStateFlow()

    private val _trackedOutcomes = MutableStateFlow<List<TrackedOutcomeEvent>>(emptyList())
    val trackedOutcomes: StateFlow<List<TrackedOutcomeEvent>> = _trackedOutcomes.asStateFlow()

    init {
        loadFromDisk()
    }

    private fun loadFromDisk() = synchronized(lock) {
        if (!storageFile.exists()) return@synchronized
        val archive = runCatching {
            val raw = storageFile.readText(Charsets.UTF_8)
            if (raw.isBlank()) null else RuleJson.json.decodeFromString<RuleEventsArchive>(raw)
        }.getOrNull() ?: return@synchronized

        val events = archive.recordedEvents.take(MAX_RECORDED_EVENTS)
        var repaired = false
        val outcomes = archive.trackedOutcomes.take(MAX_TRACKED_OUTCOMES).map { outcome ->
            val inferredSide = inferExpectedSideFromText(tag = outcome.tag, ruleName = outcome.ruleName)
            if (inferredSide != null && inferredSide != outcome.expectedSide) {
                repaired = true
                outcome.copy(expectedSide = inferredSide)
            } else {
                outcome
            }
        }
        _recordedEvents.value = events
        _trackedOutcomes.value = outcomes
        rebuildPendingIndex(outcomes)
        if (repaired) {
            persistAtomically()
        }
    }

    private fun rebuildPendingIndex(outcomes: List<TrackedOutcomeEvent>) {
        pendingSymbolTargets.clear()
        for (outcome in outcomes) {
            if (!outcome.isResolved) {
                val prev = pendingSymbolTargets[outcome.symbol]
                if (prev == null || outcome.targetAtMs < prev) {
                    pendingSymbolTargets[outcome.symbol] = outcome.targetAtMs
                }
            }
        }
    }

    fun hasDueOutcome(symbol: String, nowMs: Long = System.currentTimeMillis()): Boolean {
        val earliestTarget = pendingSymbolTargets[symbol] ?: return false
        return nowMs >= earliestTarget
    }

    fun recordSnapshotEvent(
        rule: TelemetryRule,
        action: RecordEventAction,
        historySnapshots: List<ScannerRowState>,
        matchedConditionsSummary: List<String> = emptyList()
    ): RecordedRuleEvent? = synchronized(lock) {
        if (historySnapshots.isEmpty()) return@synchronized null
        val current = historySnapshots.last()
        val scanLimit = action.includeHistoryScans.coerceAtLeast(1)
        val points = historySnapshots
            .takeLast(scanLimit)
            .map { RecordedScanPoint.fromRow(it) }

        val triggeredAt = if (current.updatedAtMs > 0L) current.updatedAtMs else System.currentTimeMillis()
        val event = RecordedRuleEvent(
            id = "evt_${triggeredAt}_${idCounter.getAndIncrement()}",
            ruleId = rule.id,
            ruleName = rule.name,
            tag = action.tag,
            symbol = current.symbol,
            timeframe = current.timeframe,
            triggeredAtMs = triggeredAt,
            matchedConditionsSummary = matchedConditionsSummary,
            historyPoints = points
        )

        val updated = (listOf(event) + _recordedEvents.value).take(MAX_RECORDED_EVENTS)
        _recordedEvents.value = updated
        persistAtomically()
        event
    }

    fun registerOutcomeTag(
        rule: TelemetryRule,
        action: TagEventAction,
        currentRow: ScannerRowState,
        historySnapshots: List<ScannerRowState> = listOf(currentRow)
    ): TrackedOutcomeEvent? = synchronized(lock) {
        if (currentRow.livePrice <= 0.0) return@synchronized null
        val triggeredAt = if (currentRow.updatedAtMs > 0L) currentRow.updatedAtMs else System.currentTimeMillis()
        val minutes = action.trackOutcomeMinutes.coerceAtLeast(1)
        val targetAt = triggeredAt + minutes * 60_000L

        val snapshot = RecordedScanPoint.fromRow(currentRow)
        val prePoints = buildPreTriggerPoints(historySnapshots, snapshot)
        val tracked = TrackedOutcomeEvent(
            id = "out_${triggeredAt}_${idCounter.getAndIncrement()}",
            ruleId = rule.id,
            ruleName = rule.name,
            tag = action.tag,
            symbol = currentRow.symbol,
            timeframe = currentRow.timeframe,
            triggeredAtMs = triggeredAt,
            entryPrice = currentRow.livePrice,
            trackOutcomeMinutes = minutes,
            targetAtMs = targetAt,
            triggerFeatures = snapshot,
            expectedSide = inferExpectedSide(rule = rule, tag = action.tag),
            flowRegime = snapshot.flowRegime,
            preTriggerPoints = prePoints,
            maxFavorableExcursionPct = 0.0,
            maxAdverseExcursionPct = 0.0
        )

        val updated = (listOf(tracked) + _trackedOutcomes.value).take(MAX_TRACKED_OUTCOMES)
        _trackedOutcomes.value = updated
        rebuildPendingIndex(updated)
        persistAtomically()
        tracked
    }

    fun onScanBatch(rows: List<ScannerRowState>): Int = synchronized(lock) {
        if (rows.isEmpty()) return@synchronized 0

        val rowByKey = HashMap<Pair<String, String>, ScannerRowState>(rows.size)
        val rowBySymbol = HashMap<String, ScannerRowState>(rows.size)
        for (row in rows) {
            rowByKey[row.symbol to row.timeframe] = row
            val prev = rowBySymbol[row.symbol]
            if (prev == null || row.updatedAtMs > prev.updatedAtMs) {
                rowBySymbol[row.symbol] = row
            }
        }

        var count = 0
        var anyResolvedNow = false

        val currentOutcomes = _trackedOutcomes.value
        val outcomeTriggersByKey = HashMap<Triple<String, String, String>, MutableList<Long>>()
        for (outcome in currentOutcomes) {
            outcomeTriggersByKey
                .getOrPut(Triple(outcome.ruleId, outcome.symbol, outcome.timeframe)) { ArrayList(2) }
                .add(outcome.triggeredAtMs)
        }

        val currentEvents = _recordedEvents.value
        val updatedEvents = currentEvents.map { evt ->
            val pairedTriggers = outcomeTriggersByKey[Triple(evt.ruleId, evt.symbol, evt.timeframe)]
            val hasPairedOutcome = pairedTriggers?.any { abs(it - evt.triggeredAtMs) <= EVENT_MATCH_TOLERANCE_MS } == true
            if (hasPairedOutcome || evt.postTriggerPoints.size >= DEFAULT_POST_TRIGGER_SCANS) {
                evt
            } else {
                val row = rowByKey[evt.symbol to evt.timeframe]
                val candidateTs = row?.updatedAtMs ?: 0L
                if (row != null &&
                    shouldCapturePostTriggerPoint(
                        triggeredAtMs = evt.triggeredAtMs,
                        horizonEndMs = evt.triggeredAtMs + DEFAULT_EVENT_POST_HORIZON_MS,
                        existingPoints = evt.postTriggerPoints,
                        candidateTs = candidateTs,
                        maxPostScans = DEFAULT_POST_TRIGGER_SCANS
                    )
                ) {
                    count++
                    evt.copy(postTriggerPoints = evt.postTriggerPoints + RecordedScanPoint.fromRow(row))
                } else {
                    evt
                }
            }
        }
        if (updatedEvents != currentEvents) {
            _recordedEvents.value = updatedEvents
        }

        val updatedOutcomes = currentOutcomes.map { outcome ->
            val row = rowByKey[outcome.symbol to outcome.timeframe]
            val priceRow = row ?: rowBySymbol[outcome.symbol]
            if (outcome.isResolved) {
                if (row == null || row.updatedAtMs <= 0L) {
                    outcome
                } else {
                    val horizonEndMs = effectiveHorizonEndMs(outcome)
                    if (row.updatedAtMs >= horizonEndMs &&
                        shouldCapturePostTriggerPoint(
                            triggeredAtMs = outcome.triggeredAtMs,
                            horizonEndMs = horizonEndMs,
                            existingPoints = outcome.postTriggerPoints,
                            candidateTs = row.updatedAtMs,
                            maxPostScans = DEFAULT_POST_TRIGGER_SCANS
                        )
                    ) {
                        count++
                        outcome.copy(
                            postTriggerPoints = outcome.postTriggerPoints + RecordedScanPoint.fromRow(row)
                        )
                    } else {
                        outcome
                    }
                }
            } else if (priceRow == null || priceRow.updatedAtMs <= 0L) {
                outcome
            } else if (priceRow.updatedAtMs >= outcome.targetAtMs && priceRow.livePrice > 0.0) {
                var nextOutcome = resolveOutcomeWithPrice(
                    outcome = outcome,
                    livePrice = priceRow.livePrice,
                    resolvedAtMs = priceRow.updatedAtMs
                )
                anyResolvedNow = true
                count++
                if (row != null) {
                    val horizonEndMs = effectiveHorizonEndMs(nextOutcome)
                    if (row.updatedAtMs >= horizonEndMs &&
                        shouldCapturePostTriggerPoint(
                            triggeredAtMs = nextOutcome.triggeredAtMs,
                            horizonEndMs = horizonEndMs,
                            existingPoints = nextOutcome.postTriggerPoints,
                            candidateTs = row.updatedAtMs,
                            maxPostScans = DEFAULT_POST_TRIGGER_SCANS
                        )
                    ) {
                        nextOutcome = nextOutcome.copy(
                            postTriggerPoints = nextOutcome.postTriggerPoints + RecordedScanPoint.fromRow(row)
                        )
                    }
                }
                nextOutcome
            } else {
                var nextOutcome = updateOutcomeExcursions(outcome, priceRow.livePrice)
                if (row != null &&
                    shouldCapturePostTriggerPoint(
                        triggeredAtMs = outcome.triggeredAtMs,
                        horizonEndMs = outcome.targetAtMs,
                        existingPoints = outcome.postTriggerPoints,
                        candidateTs = row.updatedAtMs,
                        maxPostScans = DEFAULT_POST_TRIGGER_SCANS
                    )
                ) {
                    nextOutcome = nextOutcome.copy(
                        postTriggerPoints = nextOutcome.postTriggerPoints + RecordedScanPoint.fromRow(row)
                    )
                    count++
                } else if (nextOutcome != outcome) {
                    count++
                }
                nextOutcome
            }
        }
        if (updatedOutcomes != currentOutcomes) {
            _trackedOutcomes.value = updatedOutcomes
        }
        if (anyResolvedNow) {
            rebuildPendingIndex(_trackedOutcomes.value)
        }
        if (count > 0) {
            persistAtomically()
        }
        count
    }

    fun onLivePriceTick(
        symbol: String,
        livePrice: Double,
        nowMs: Long = System.currentTimeMillis()
    ): Int {
        if (livePrice <= 0.0 || !hasPendingOutcome(symbol)) return 0

        return synchronized(lock) {
            if (!hasPendingOutcome(symbol)) return@synchronized 0

            var resolvedCount = 0
            var anyExcursionChanged = false
            val updated = _trackedOutcomes.value.map { outcome ->
                if (outcome.isResolved || outcome.symbol != symbol) {
                    outcome
                } else if (nowMs >= outcome.targetAtMs) {
                    resolvedCount++
                    resolveOutcomeWithPrice(
                        outcome = outcome,
                        livePrice = livePrice,
                        resolvedAtMs = nowMs
                    )
                } else {
                    val withExcursion = updateOutcomeExcursions(outcome, livePrice)
                    if (withExcursion != outcome) {
                        anyExcursionChanged = true
                    }
                    withExcursion
                }
            }

            if (anyExcursionChanged || resolvedCount > 0) {
                _trackedOutcomes.value = updated
            }
            if (resolvedCount > 0) {
                rebuildPendingIndex(updated)
                persistAtomically()
            }
            resolvedCount
        }
    }

    fun hasPendingOutcome(symbol: String): Boolean = pendingSymbolTargets.containsKey(symbol)

    fun exportSingleOutcomeCsv(outcomeId: String): String? = synchronized(lock) {
        val outcome = _trackedOutcomes.value.firstOrNull { it.id == outcomeId } ?: return@synchronized null
        formatSingleOutcomeCsv(outcome, _recordedEvents.value)
    }

    fun exportOutcomesCsv(): String = synchronized(lock) {
        val sb = StringBuilder()
        sb.appendLine(
            "id,ruleId,ruleName,tag,symbol,timeframe,triggeredAtMs,trackOutcomeMinutes," +
                "targetAtMs,isResolved,entryPrice,resolvedPrice,forwardReturnPct," +
                "struct,tact,inv,crowd,trade,oiDeltaPct,oi20bPct,effortRatio," +
                "volScale,change24hPct,confirmedStage,oiRegime,flowRegime,expectedSide,directionalReturnPct"
        )
        for (item in _trackedOutcomes.value) {
            val f = item.triggerFeatures
            val resolvedFlowRegime = item.flowRegime.ifBlank { f.flowRegime }
            sb.append(csvCell(item.id)).append(',')
            sb.append(csvCell(item.ruleId)).append(',')
            sb.append(csvCell(item.ruleName)).append(',')
            sb.append(csvCell(item.tag)).append(',')
            sb.append(csvCell(item.symbol)).append(',')
            sb.append(csvCell(item.timeframe)).append(',')
            sb.append(item.triggeredAtMs).append(',')
            sb.append(item.trackOutcomeMinutes).append(',')
            sb.append(item.targetAtMs).append(',')
            sb.append(item.isResolved).append(',')
            sb.append(formatNum(item.entryPrice)).append(',')
            sb.append(item.resolvedPrice?.let { formatNum(it) } ?: "").append(',')
            sb.append(item.forwardReturnPct?.let { "%.4f".format(Locale.US, it) } ?: "").append(',')
            sb.append(f.struct).append(',')
            sb.append(f.tact).append(',')
            sb.append(f.inv).append(',')
            sb.append(f.crowd).append(',')
            sb.append(f.trade).append(',')
            sb.append("%.4f".format(Locale.US, f.oiDeltaPct)).append(',')
            sb.append("%.4f".format(Locale.US, f.oi20bPct)).append(',')
            sb.append("%.4f".format(Locale.US, f.effortRatio)).append(',')
            sb.append("%.4f".format(Locale.US, f.volScale)).append(',')
            sb.append("%.4f".format(Locale.US, f.change24hPct)).append(',')
            sb.append(csvCell(f.confirmedStage)).append(',')
            sb.append(csvCell(f.oiRegime)).append(',')
            sb.append(csvCell(resolvedFlowRegime)).append(',')
            sb.append(csvCell(item.expectedSide ?: "")).append(',')
            sb.append(item.effectiveReturnPct?.let { "%.4f".format(Locale.US, it) } ?: "")
            sb.appendLine()
        }
        sb.toString()
    }

    private fun inferExpectedSide(rule: TelemetryRule, tag: String): String? {
        val botSide = rule.actions
            .filterIsInstance<PaperBotAction>()
            .firstOrNull()
            ?.side
            ?.trim()
            ?.uppercase(Locale.US)
        if (botSide == PaperBotEngine.SIDE_LONG || botSide == PaperBotEngine.SIDE_SHORT) {
            return botSide
        }
        return inferExpectedSideFromText(tag = tag, ruleName = rule.name)
    }

    private fun inferExpectedSideFromText(tag: String, ruleName: String): String? {
        val combined = "$tag $ruleName".uppercase(Locale.US)
        return when {
            combined.contains("_LONG") || combined.contains(" LONG") -> PaperBotEngine.SIDE_LONG
            combined.contains("_SHORT") || combined.contains(" SHORT") -> PaperBotEngine.SIDE_SHORT
            combined.contains("A_PLUS") || combined.contains("BULL") -> PaperBotEngine.SIDE_LONG
            combined.contains("FADE") || combined.contains("BEAR") -> PaperBotEngine.SIDE_SHORT
            else -> null
        }
    }

    private fun persistAtomically() {
        runCatching {
            val parent = storageFile.parentFile
            if (parent != null && !parent.exists()) {
                parent.mkdirs()
            }
            val payload = RuleJson.json.encodeToString(
                RuleEventsArchive(
                    recordedEvents = _recordedEvents.value,
                    trackedOutcomes = _trackedOutcomes.value
                )
            )
            val tmpFile = File(parent, "${storageFile.name}.tmp")
            tmpFile.writeText(payload, Charsets.UTF_8)
            try {
                Files.move(
                    tmpFile.toPath(),
                    storageFile.toPath(),
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE
                )
            } catch (_: Throwable) {
                Files.move(
                    tmpFile.toPath(),
                    storageFile.toPath(),
                    StandardCopyOption.REPLACE_EXISTING
                )
            }
        }
    }

    private fun csvCell(raw: String): String {
        val needsQuotes = raw.contains(',') || raw.contains('"') || raw.contains('\n') || raw.contains('\r')
        return if (needsQuotes) {
            "\"${raw.replace("\"", "\"\"")}\""
        } else {
            raw
        }
    }

    private fun formatNum(value: Double): String =
        "%.8f".format(Locale.US, value).trimEnd('0').trimEnd('.')

    companion object {
        const val FILE_NAME = "rule_events.json"
        const val MAX_RECORDED_EVENTS = 1000
        const val MAX_TRACKED_OUTCOMES = 2500
        const val DEFAULT_POST_TRIGGER_SCANS = 12
        const val HISTORY_SOURCE_OUTCOME_PRE = "OUTCOME_PRE_TRIGGER"
        const val HISTORY_SOURCE_RECORDED_EVENT = "RECORDED_EVENT"
        const val HISTORY_SOURCE_TRIGGER_FALLBACK = "TRIGGER_ONLY_FALLBACK"
        private const val DEFAULT_EVENT_POST_HORIZON_MS = 30 * 60_000L
        private const val RESOLUTION_CAPTURE_GRACE_MS = 10 * 60_000L
        private const val EVENT_MATCH_TOLERANCE_MS = 2_000L

        private fun buildPreTriggerPoints(
            historySnapshots: List<ScannerRowState>,
            triggerSnapshot: RecordedScanPoint
        ): List<RecordedScanPoint> {
            val byTs = LinkedHashMap<Long, RecordedScanPoint>()
            for (snap in historySnapshots.takeLast(TelemetryHistoryBuffer.MAX_HISTORY_SCANS)) {
                val pt = RecordedScanPoint.fromRow(snap)
                if (pt.timestampMs <= triggerSnapshot.timestampMs) {
                    byTs[pt.timestampMs] = pt
                }
            }
            byTs[triggerSnapshot.timestampMs] = triggerSnapshot
            return byTs.values
                .sortedBy { it.timestampMs }
                .takeLast(TelemetryHistoryBuffer.MAX_HISTORY_SCANS)
        }

        private fun effectiveHorizonEndMs(outcome: TrackedOutcomeEvent): Long =
            if (outcome.isResolved && outcome.resolvedAtMs != null) {
                minOf(outcome.targetAtMs, outcome.resolvedAtMs)
            } else {
                outcome.targetAtMs
            }

        private fun postTriggerBucket(
            triggeredAtMs: Long,
            horizonMs: Long,
            timestampMs: Long,
            intermediateSlots: Int
        ): Int = (((timestampMs - triggeredAtMs).coerceAtLeast(0L) * intermediateSlots) / horizonMs)
            .toInt()
            .coerceIn(0, intermediateSlots - 1)

        private fun shouldCapturePostTriggerPoint(
            triggeredAtMs: Long,
            horizonEndMs: Long,
            existingPoints: List<RecordedScanPoint>,
            candidateTs: Long,
            maxPostScans: Int = DEFAULT_POST_TRIGGER_SCANS
        ): Boolean {
            if (maxPostScans <= 0 || candidateTs <= triggeredAtMs) return false
            val lastPostTs = existingPoints.lastOrNull()?.timestampMs ?: triggeredAtMs
            if (candidateTs <= lastPostTs) return false
            if (existingPoints.size >= maxPostScans) return false
            return if (candidateTs >= horizonEndMs) {
                candidateTs <= horizonEndMs + RESOLUTION_CAPTURE_GRACE_MS &&
                    existingPoints.none { it.timestampMs >= horizonEndMs }
            } else {
                val intermediateSlots = maxPostScans - 1
                if (intermediateSlots <= 0 || existingPoints.size >= intermediateSlots) return false
                val horizonMs = (horizonEndMs - triggeredAtMs).coerceAtLeast(1L)
                val candidateBucket = postTriggerBucket(triggeredAtMs, horizonMs, candidateTs, intermediateSlots)
                val lastBucket = existingPoints.lastOrNull()?.let {
                    postTriggerBucket(triggeredAtMs, horizonMs, it.timestampMs, intermediateSlots)
                } ?: -1
                candidateBucket > lastBucket
            }
        }

        private fun directionalReturnPct(outcome: TrackedOutcomeEvent, livePrice: Double): Double? {
            if (!livePrice.isFinite() || livePrice <= 0.0 || !outcome.entryPrice.isFinite() || outcome.entryPrice <= 0.0) {
                return null
            }
            val rawRet = ((livePrice - outcome.entryPrice) / outcome.entryPrice) * 100.0
            if (!rawRet.isFinite()) return null
            return if (outcome.expectedSide.equals("SHORT", ignoreCase = true)) -rawRet else rawRet
        }

        private fun updateOutcomeExcursions(outcome: TrackedOutcomeEvent, livePrice: Double): TrackedOutcomeEvent {
            val dirRet = directionalReturnPct(outcome, livePrice) ?: return outcome
            val prevMfe = outcome.maxFavorableExcursionPct ?: 0.0
            val prevMae = outcome.maxAdverseExcursionPct ?: 0.0
            val nextMfe = maxOf(prevMfe, dirRet)
            val nextMae = minOf(prevMae, dirRet)
            return if (nextMfe == outcome.maxFavorableExcursionPct && nextMae == outcome.maxAdverseExcursionPct) {
                outcome
            } else {
                outcome.copy(
                    maxFavorableExcursionPct = nextMfe,
                    maxAdverseExcursionPct = nextMae
                )
            }
        }

        private fun resolveOutcomeWithPrice(
            outcome: TrackedOutcomeEvent,
            livePrice: Double,
            resolvedAtMs: Long
        ): TrackedOutcomeEvent {
            val rawRetPct = if (outcome.entryPrice > 0.0) {
                ((livePrice - outcome.entryPrice) / outcome.entryPrice) * 100.0
            } else {
                0.0
            }
            val withExcursion = updateOutcomeExcursions(outcome, livePrice)
            return withExcursion.copy(
                resolvedPrice = livePrice,
                forwardReturnPct = rawRetPct,
                resolvedAtMs = resolvedAtMs,
                isResolved = true
            )
        }

        private fun matchRecordedEventForOutcome(
            outcome: TrackedOutcomeEvent,
            recordedEvents: List<RecordedRuleEvent>
        ): RecordedRuleEvent? = recordedEvents.firstOrNull { evt ->
            evt.ruleId == outcome.ruleId &&
                evt.symbol == outcome.symbol &&
                evt.timeframe == outcome.timeframe &&
                abs(evt.triggeredAtMs - outcome.triggeredAtMs) <= EVENT_MATCH_TOLERANCE_MS
        }

        fun resolveEventPostTriggerPoints(
            event: RecordedRuleEvent,
            trackedOutcomes: List<TrackedOutcomeEvent> = emptyList(),
            triggerTs: Long = event.historyPoints.lastOrNull()?.timestampMs ?: event.triggeredAtMs
        ): List<RecordedScanPoint> {
            val postByTs = LinkedHashMap<Long, RecordedScanPoint>()
            for (pt in event.postTriggerPoints) {
                if (pt.timestampMs > triggerTs) {
                    postByTs[pt.timestampMs] = pt
                }
            }
            val matchedOutcome = trackedOutcomes.firstOrNull { out ->
                out.ruleId == event.ruleId &&
                    out.symbol == event.symbol &&
                    out.timeframe == event.timeframe &&
                    abs(out.triggeredAtMs - event.triggeredAtMs) <= EVENT_MATCH_TOLERANCE_MS
            }
            if (matchedOutcome != null) {
                for (pt in matchedOutcome.postTriggerPoints) {
                    if (pt.timestampMs > triggerTs && pt.timestampMs !in postByTs) {
                        postByTs[pt.timestampMs] = pt
                    }
                }
            }
            return postByTs.values.sortedBy { it.timestampMs }
        }

        fun resolveOutcomeTrajectory(
            outcome: TrackedOutcomeEvent,
            recordedEvents: List<RecordedRuleEvent> = emptyList()
        ): OutcomeTrajectory {
            val matchedEvent = matchRecordedEventForOutcome(outcome, recordedEvents)
            val eventPre = matchedEvent?.historyPoints
                ?.distinctBy { it.timestampMs }
                ?.sortedBy { it.timestampMs }
                .orEmpty()
            val storedPre = outcome.preTriggerPoints
                .distinctBy { it.timestampMs }
                .sortedBy { it.timestampMs }

            val prePoints: List<RecordedScanPoint>
            val historySource: String
            when {
                eventPre.size > storedPre.size && eventPre.isNotEmpty() -> {
                    prePoints = eventPre
                    historySource = HISTORY_SOURCE_RECORDED_EVENT
                }
                storedPre.isNotEmpty() -> {
                    prePoints = storedPre
                    historySource = HISTORY_SOURCE_OUTCOME_PRE
                }
                eventPre.isNotEmpty() -> {
                    prePoints = eventPre
                    historySource = HISTORY_SOURCE_RECORDED_EVENT
                }
                else -> {
                    prePoints = listOf(outcome.triggerFeatures)
                    historySource = HISTORY_SOURCE_TRIGGER_FALLBACK
                }
            }

            val t0Ts = prePoints.last().timestampMs
            val postByTs = LinkedHashMap<Long, RecordedScanPoint>()
            for (pt in outcome.postTriggerPoints) {
                if (pt.timestampMs > t0Ts) {
                    postByTs[pt.timestampMs] = pt
                }
            }
            if (matchedEvent != null) {
                for (pt in matchedEvent.postTriggerPoints) {
                    if (pt.timestampMs > t0Ts && pt.timestampMs !in postByTs) {
                        postByTs[pt.timestampMs] = pt
                    }
                }
            }
            val postPoints = postByTs.values.sortedBy { it.timestampMs }

            val steps = ArrayList<OutcomeScanStep>(prePoints.size + postPoints.size)
            val triggerIdx = prePoints.lastIndex
            for (i in prePoints.indices) {
                val offset = i - triggerIdx
                steps.add(
                    OutcomeScanStep(
                        scanLabel = if (offset == 0) "t0" else "t$offset",
                        scanOffset = offset,
                        scanPhase = if (offset == 0) "TRIGGER" else "PRE_TRIGGER",
                        point = prePoints[i]
                    )
                )
            }
            for ((idx, pt) in postPoints.withIndex()) {
                val offset = idx + 1
                steps.add(
                    OutcomeScanStep(
                        scanLabel = "t+$offset",
                        scanOffset = offset,
                        scanPhase = "POST_TRIGGER",
                        point = pt
                    )
                )
            }

            return OutcomeTrajectory(
                outcomeId = outcome.id,
                matchedEventId = matchedEvent?.id,
                historySource = historySource,
                preTriggerPoints = prePoints,
                postTriggerPoints = postPoints,
                steps = steps
            )
        }

        fun formatSingleOutcomeCsv(
            outcome: TrackedOutcomeEvent,
            recordedEvents: List<RecordedRuleEvent> = emptyList()
        ): String {
            val trajectory = resolveOutcomeTrajectory(outcome, recordedEvents)
            val sb = StringBuilder()
            sb.appendLine(
                "outcomeId,ruleId,ruleName,tag,symbol,timeframe,triggeredAtMs,trackOutcomeMinutes," +
                    "targetAtMs,isResolved,entryPrice,resolvedPrice,forwardReturnPct," +
                    "expectedSide,directionalReturnPct,resolvedAtMs," +
                    "maxFavorableExcursionPct,maxAdverseExcursionPct,historySource,matchedEventId," +
                    "scanLabel,scanOffset,scanPhase,timestampMs,livePrice," +
                    "struct,tact,inv,crowd,trade,oiDeltaPct,oi20bPct,effortRatio,volScale,change24hPct," +
                    "confirmedStage,bearSubStage,oiRegime,flowRegime"
            )
            for (step in trajectory.steps) {
                val pt = step.point
                sb.append(csvCellStatic(outcome.id)).append(',')
                sb.append(csvCellStatic(outcome.ruleId)).append(',')
                sb.append(csvCellStatic(outcome.ruleName)).append(',')
                sb.append(csvCellStatic(outcome.tag)).append(',')
                sb.append(csvCellStatic(outcome.symbol)).append(',')
                sb.append(csvCellStatic(outcome.timeframe)).append(',')
                sb.append(outcome.triggeredAtMs).append(',')
                sb.append(outcome.trackOutcomeMinutes).append(',')
                sb.append(outcome.targetAtMs).append(',')
                sb.append(outcome.isResolved).append(',')
                sb.append(formatNumStatic(outcome.entryPrice)).append(',')
                sb.append(outcome.resolvedPrice?.let { formatNumStatic(it) } ?: "").append(',')
                sb.append(outcome.forwardReturnPct?.let { "%.4f".format(Locale.US, it) } ?: "").append(',')
                sb.append(csvCellStatic(outcome.expectedSide ?: "")).append(',')
                sb.append(outcome.effectiveReturnPct?.let { "%.4f".format(Locale.US, it) } ?: "").append(',')
                sb.append(outcome.resolvedAtMs?.toString() ?: "").append(',')
                sb.append(outcome.maxFavorableExcursionPct?.let { "%.4f".format(Locale.US, it) } ?: "").append(',')
                sb.append(outcome.maxAdverseExcursionPct?.let { "%.4f".format(Locale.US, it) } ?: "").append(',')
                sb.append(csvCellStatic(trajectory.historySource)).append(',')
                sb.append(csvCellStatic(trajectory.matchedEventId ?: "")).append(',')
                sb.append(csvCellStatic(step.scanLabel)).append(',')
                sb.append(step.scanOffset).append(',')
                sb.append(csvCellStatic(step.scanPhase)).append(',')
                sb.append(pt.timestampMs).append(',')
                sb.append(formatNumStatic(pt.livePrice)).append(',')
                sb.append(pt.struct).append(',')
                sb.append(pt.tact).append(',')
                sb.append(pt.inv).append(',')
                sb.append(pt.crowd).append(',')
                sb.append(pt.trade).append(',')
                sb.append("%.4f".format(Locale.US, pt.oiDeltaPct)).append(',')
                sb.append("%.4f".format(Locale.US, pt.oi20bPct)).append(',')
                sb.append("%.4f".format(Locale.US, pt.effortRatio)).append(',')
                sb.append("%.4f".format(Locale.US, pt.volScale)).append(',')
                sb.append("%.4f".format(Locale.US, pt.change24hPct)).append(',')
                sb.append(csvCellStatic(pt.confirmedStage)).append(',')
                sb.append(csvCellStatic(pt.bearSubStage)).append(',')
                sb.append(csvCellStatic(pt.oiRegime)).append(',')
                sb.append(csvCellStatic(pt.flowRegime))
                sb.appendLine()
            }
            return sb.toString()
        }

        private fun csvCellStatic(raw: String): String {
            val needsQuotes = raw.contains(',') || raw.contains('"') || raw.contains('\n') || raw.contains('\r')
            return if (needsQuotes) "\"${raw.replace("\"", "\"\"")}\"" else raw
        }

        private fun formatNumStatic(value: Double): String =
            "%.8f".format(Locale.US, value).trimEnd('0').trimEnd('.')
    }
}
