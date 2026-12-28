package io.rebble.libpebblecommon.plugin

import io.rebble.libpebblecommon.WatchConfigFlow
import io.rebble.libpebblecommon.calendar.CalendarEvent
import io.rebble.libpebblecommon.calendar.SystemCalendar
import io.rebble.libpebblecommon.calendar.anchorAllDayToUtc
import io.rebble.libpebblecommon.calendar.transformDescription
import io.rebble.libpebblecommon.connection.endpointmanager.blobdb.TimeProvider
import io.rebble.libpebblecommon.database.dao.CalendarDao
import io.rebble.libpebblecommon.database.entity.CalendarEntity
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.flow.sample
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toLocalDateTime
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.encodeToJsonElement
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.Uuid

/**
 * Built-in calendar plugin. One instance per upcoming event across the user's enabled calendars,
 * soonest first, so a watchface binding `instanceId` "0" always has the next event.
 */
internal class CalendarPlugin(
    private val systemCalendar: SystemCalendar,
    private val calendarDao: CalendarDao,
    private val timeProvider: TimeProvider,
    private val watchConfig: WatchConfigFlow,
) : NativePlugin {
    override val pluginUuid: Uuid = BuiltInPlugins.CALENDAR
    override val name: String = "Calendar"
    override val description: String = "Upcoming events from the phone's calendars, soonest first."

    override val sources: List<SourceDeclaration> = listOf(
        SourceDeclaration(
            category = CATEGORY,
            items = listOf(ITEM_EVENT),
            properties = mapOf(
                SourceInstance.PROPERTY_NAME to TEXT_SHAPES,
                PROPERTY_LOCATION to TEXT_SHAPES,
                PROPERTY_DESCRIPTION to listOf(SourceShapeNames.LONG_TEXT),
                PROPERTY_STARTS_AT to TEXT_SHAPES + SourceShapeNames.TIMESTAMP,
                PROPERTY_ENDS_AT to
                    listOf(SourceShapeNames.SHORT_TEXT, SourceShapeNames.TIMESTAMP),
                PROPERTY_ALL_DAY to listOf(SourceShapeNames.BOOLEAN),
                PROPERTY_CALENDAR to listOf(SourceShapeNames.SHORT_TEXT),
            ),
            supportsMultiple = true,
            // Nobody grants the calendar to the calendar: this plugin is the root of the data,
            // so the permission it is named after is what it asks of whoever reads it.
            callerPermissions = listOf(PluginPermission(PluginPermissions.CALENDAR)),
            suggestedRefreshIntervalSec = 300,
        ),
    )

    override fun observe(
        category: String,
        item: String,
        properties: List<String>?,
        iconPixelSize: IconPixelSize?,
        limit: Int?,
    ): Flow<SourceEnvelope> {
        if (!serves(category, item)) return emptyFlow()
        return observeEvents(properties, limit, null)
    }

    private val observerLock = Mutex()
    private var observer: Flow<Unit>? = null

    private suspend fun changes() = observerLock.withLock {
        observer ?: systemCalendar.registerForCalendarChanges()?.also { observer = it }
    }

    private fun providerChanges() = flow {
        var source = changes()
        // Permission may be granted while this subscription stays open.
        while (source == null) {
            delay(REFRESH_INTERVAL)
            source = changes()
        }
        emitAll(source.sample(CHANGE_DEBOUNCE))
    }

    fun observeEvents(
        properties: List<String>?,
        limit: Int?,
        window: CalendarWindow?,
    ): Flow<SourceEnvelope> {
        val withDescription = properties == null || PROPERTY_DESCRIPTION in properties
        // Only upcoming events age out. Keep a slower fallback for missed provider notifications.
        val interval = if (window == null) REFRESH_INTERVAL else 30.minutes
        val showDeclined = watchConfig.flow.map { it.watchConfig.calendarShowDeclinedEvents }
            .distinctUntilChanged()
        return combine(
            calendarDao.getFlow(),
            showDeclined,
            merge(tick(interval), providerChanges()),
        ) { cals, showDeclined, _ ->
            val events = if (systemCalendar.hasPermission()) {
                val range = window ?: CalendarWindow.upcoming(timeProvider.now())
                range.load(cals, showDeclined, limit ?: MAX_EVENTS, systemCalendar::getCalendarEvents)
            } else emptyList()
            toEnvelope(events, withDescription)
        }.distinctUntilChanged()
    }

    private fun toEnvelope(events: List<EventInCalendar>, withDescription: Boolean) =
        SourceEnvelope(
            pluginUuid = pluginUuid.toString(),
            validUntilMs = null,
            instances = events.mapIndexed { index, event ->
                toInstance(index, event, withDescription)
            },
        )

    private fun toInstance(
        index: Int,
        entry: EventInCalendar,
        withDescription: Boolean,
    ): SourceInstance {
        val event = entry.event
        val startsAt = if (event.allDay) ALL_DAY_LABEL else event.startTime.localTime()
        return SourceInstance(
            instanceId = index.toString(),
            properties = buildMap {
                put(SourceInstance.PROPERTY_NAME, textShapes(event.title))
                event.location?.takeIf { it.isNotBlank() }?.let {
                    put(PROPERTY_LOCATION, textShapes(it))
                }
                if (withDescription) {
                    transformDescription(event.description).takeIf { it.isNotBlank() }?.let {
                        put(
                            PROPERTY_DESCRIPTION,
                            mapOf(SourceShapeNames.LONG_TEXT to encode(LongTextShape(it))),
                        )
                    }
                }
                // The rendered time reads on any tile; the timestamp lets a watchface count
                // down to it, which it can only do with the raw moment.
                put(
                    PROPERTY_STARTS_AT,
                    textShapes(startsAt) +
                        (SourceShapeNames.TIMESTAMP to
                            encode(TimestampShape(event.startTime.epochSeconds))),
                )
                put(
                    PROPERTY_ENDS_AT,
                    mapOf(
                        SourceShapeNames.SHORT_TEXT to encode(
                            ShortTextShape(
                                if (event.allDay) ALL_DAY_LABEL else event.endTime.localTime()
                            )
                        ),
                        SourceShapeNames.TIMESTAMP to
                            encode(TimestampShape(event.endTime.epochSeconds)),
                    ),
                )
                put(
                    PROPERTY_ALL_DAY,
                    mapOf(
                        SourceShapeNames.BOOLEAN to encode(BooleanShape(event.allDay)),
                    ),
                )
                put(
                    PROPERTY_CALENDAR,
                    mapOf(
                        SourceShapeNames.SHORT_TEXT to encode(ShortTextShape(entry.calendarName)),
                    ),
                )
            },
        )
    }

    private fun textShapes(reading: String) = mapOf(
        SourceShapeNames.SHORT_TEXT to encode(ShortTextShape(reading)),
        SourceShapeNames.LONG_TEXT to encode(LongTextShape(reading)),
    )

    private fun tick(interval: Duration) = flow {
        var lastPermission: Boolean? = null
        var elapsed = Duration.ZERO
        while (true) {
            val permitted = systemCalendar.hasPermission()
            if (permitted != lastPermission || elapsed >= interval) {
                emit(Unit)
                lastPermission = permitted
                elapsed = Duration.ZERO
            }
            delay(REFRESH_INTERVAL)
            elapsed += REFRESH_INTERVAL
        }
    }

    private inline fun <reified T> encode(value: T): JsonElement = Json.encodeToJsonElement(value)

    companion object {
        const val CATEGORY: String = "calendar"
        const val ITEM_EVENT: String = "event"
        const val PROPERTY_LOCATION: String = "location"
        const val PROPERTY_DESCRIPTION: String = "description"
        const val PROPERTY_STARTS_AT: String = "starts_at"
        const val PROPERTY_ENDS_AT: String = "ends_at"
        const val PROPERTY_ALL_DAY: String = "all_day"
        const val PROPERTY_CALENDAR: String = "calendar"

        private const val ALL_DAY_LABEL = "All day"
        private const val MAX_EVENTS = 10
        private val REFRESH_INTERVAL = 1.minutes
        private val CHANGE_DEBOUNCE = 5.seconds
        private val TEXT_SHAPES =
            listOf(SourceShapeNames.SHORT_TEXT, SourceShapeNames.LONG_TEXT)
    }
}

internal data class EventInCalendar(val event: CalendarEvent, val calendarName: String)

internal fun SourceRequest.calendarWindow(): CalendarWindow? {
    val start = from?.let { Instant.fromEpochSeconds(it) } ?: return null
    val end = to?.let { Instant.fromEpochSeconds(it) } ?: return null
    // Leave room for local offsets at the limits of calendar date arithmetic.
    if (start <= Instant.DISTANT_PAST || end >= Instant.DISTANT_FUTURE) return null
    if (end <= start || end - start > 62.days) return null
    return CalendarWindow(start, end, TimeZone.currentSystemDefault())
}

internal class CalendarWindow(
    private val start: Instant,
    private val end: Instant,
    private val timeZone: TimeZone?,
) {
    // All-day dates are stored at UTC midnight. Include both representations in the provider query.
    private val allDayStart = timeZone?.let { start.anchorAllDayToUtc(it) } ?: start
    private val allDayEnd = timeZone?.let { end.anchorAllDayToUtc(it) } ?: end

    suspend fun load(
        calendars: List<CalendarEntity>,
        showDeclined: Boolean,
        limit: Int,
        query: suspend (CalendarEntity, Instant, Instant) -> List<CalendarEvent>,
    ): List<EventInCalendar> = calendars
        .filter { it.enabled }
        .flatMap { calendar ->
            query(calendar, minOf(start, allDayStart), maxOf(end, allDayEnd))
                .filter { showDeclined || !it.declinedByCurrentUser }
                .map { EventInCalendar(it, calendar.name) }
        }
        .let { select(it, limit) }

    fun select(events: List<EventInCalendar>, limit: Int): List<EventInCalendar> =
        events.filter { (event) ->
            // For rolling subscriptions the provider already applied the upper bound
            // before converting local all-day events to UTC midnight.
            if (timeZone == null && event.allDay) event.endTime > start
            else if (event.allDay) event.endTime > allDayStart && event.startTime < allDayEnd
            else event.endTime > start && event.startTime < end
        }
            .sortedBy { it.event.startTime }
            .take(limit)

    companion object {
        fun upcoming(now: Instant): CalendarWindow = CalendarWindow(now, now + 7.days, timeZone = null)
    }
}

private fun Instant.localTime(): String {
    val local = toLocalDateTime(TimeZone.currentSystemDefault())
    return "${local.hour.toString().padStart(2, '0')}:${local.minute.toString().padStart(2, '0')}"
}

private fun Instant.localDay(): String =
    toLocalDateTime(TimeZone.currentSystemDefault()).dayOfWeek.name
        .lowercase()
        .replaceFirstChar { it.uppercase() }
        .take(3)
