package io.rebble.libpebblecommon.plugin

import io.rebble.libpebblecommon.calendar.CalendarEvent
import io.rebble.libpebblecommon.database.entity.CalendarEntity
import kotlinx.coroutines.test.runTest
import kotlinx.datetime.LocalDate
import kotlinx.datetime.TimeZone
import kotlinx.datetime.atStartOfDayIn
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.hours
import kotlin.time.Instant

private val NOW = Instant.fromEpochSeconds(1_700_000_000)

private fun entry(
    title: String,
    startsInHours: Long,
    durationHours: Long = 1,
    calendarName: String = "Work",
) = EventInCalendar(
    event = CalendarEvent(
        id = title,
        calendarId = "cal",
        title = title,
        description = "",
        location = null,
        startTime = NOW + startsInHours.hours,
        endTime = NOW + (startsInHours + durationHours).hours,
        allDay = false,
        attendees = emptyList(),
        recurs = false,
        reminders = emptyList(),
        availability = CalendarEvent.Availability.Busy,
        status = CalendarEvent.Status.Confirmed,
        baseEventId = title,
    ),
    calendarName = calendarName,
)

class CalendarPluginTest {

    private val work = CalendarEntity(
        platformId = "cal", name = "Work", ownerName = "", ownerId = "", color = 0, enabled = true,
    )

    @Test
    fun fixedRangeQueriesTheWholeMonthAndKeepsFinishedEvents() = runTest {
        val from = NOW - 10.days
        val to = NOW + 21.days
        val window = CalendarWindow(from, to, TimeZone.UTC)
        val events = window.load(listOf(work), false, 200) { _, start, end ->
            assertEquals(from, start)
            assertEquals(to, end)
            listOf(
                entry("At end", 21 * 24L),
                entry("Next fortnight", 14 * 24L),
                entry("Finished today", -2),
                entry("Last week", -7 * 24L),
                entry("Ends at start", -241),
                entry("Overlaps start", -241, durationHours = 2),
            ).map { it.event }
        }
        assertEquals(
            listOf("Overlaps start", "Last week", "Finished today", "Next fortnight"),
            events.map { it.event.title },
        )
    }

    @Test
    fun upcomingKeepsProviderAllDayEventAtLocalEndOfWeek() = runTest {
        // In Tokyo this query ends at 01:00 on March 8. EventKit returned
        // midnight on March 8 before its date was anchored to UTC.
        val now = Instant.parse("2026-02-28T16:00:00Z")
        val date = Instant.parse("2026-03-08T00:00:00Z")
        val holiday = entry("Holiday", 0).event.copy(
            startTime = date, endTime = date + 1.days, allDay = true,
        )
        val events = CalendarWindow.upcoming(now).load(listOf(work), false, 10) { _, _, to ->
            assertEquals(now + 7.days, to)
            listOf(holiday)
        }
        assertEquals(listOf(holiday), events.map { it.event })
    }

    @Test
    fun localMonthExcludesAdjacentAllDayDatesOnEitherSideOfUtc() = runTest {
        val march = Instant.parse("2026-03-01T00:00:00Z")
        val april = march + 31.days
        fun allDay(date: Instant) = entry("Holiday", 0).event.copy(
            startTime = date, endTime = date + 1.days, allDay = true,
        )
        for (zone in listOf("Europe/Paris", "America/New_York")) {
            val timeZone = TimeZone.of(zone)
            val start = LocalDate(2026, 3, 1).atStartOfDayIn(timeZone)
            val end = LocalDate(2026, 4, 1).atStartOfDayIn(timeZone)
            val events = CalendarWindow(start, end, timeZone).load(listOf(work), false, 10) { _, from, to ->
                assertEquals(minOf(start, march), from)
                assertEquals(maxOf(end, april), to)
                listOf(march - 1.days, march, april - 1.days, april).map(::allDay)
            }
            assertEquals(listOf(march, april - 1.days), events.map { it.event.startTime })
        }
    }

    @Test
    fun defaultQueryStartsAtNowAndStopsAtOneWeek() = runTest {
        val events = CalendarWindow.upcoming(NOW).load(listOf(work), false, 10) { _, start, end ->
            assertEquals(NOW, start)
            assertEquals(NOW + 7.days, end)
            listOf(entry("Finished", -2), entry("Soon", 1), entry("At end", 168)).map { it.event }
        }
        assertEquals(listOf("Soon"), events.map { it.event.title })
    }

    @Test
    fun fixedRangeRequiresBothBoundsInOrderAndAtMost62Days() {
        val request = SourceRequest("calendar", "event", from = 0, to = 62.days.inWholeSeconds)
        assertNotNull(request.calendarWindow())
        assertNull(request.copy(from = null).calendarWindow())
        assertNull(request.copy(to = null).calendarWindow())
        assertNull(request.copy(to = 0).calendarWindow())
        assertNull(request.copy(to = -1).calendarWindow())
        assertNull(request.copy(from = -1).calendarWindow())
        val earliest = Instant.fromEpochSeconds(Long.MIN_VALUE).epochSeconds
        val latest = Instant.fromEpochSeconds(Long.MAX_VALUE).epochSeconds
        assertNull(request.copy(from = earliest, to = earliest + 60).calendarWindow())
        assertNull(request.copy(from = latest - 60, to = latest).calendarWindow())
        assertNull(request.copy(from = Long.MIN_VALUE, to = Long.MAX_VALUE).calendarWindow())
    }

    @Test
    fun eventsAreOrderedByStartTimeAcrossCalendars() {
        val ordered = CalendarWindow.upcoming(NOW).select(listOf(
            entry("Standup", startsInHours = 3, calendarName = "Work"),
            entry("Dentist", startsInHours = 1, calendarName = "Personal"),
        ), limit = 10)

        assertEquals(listOf("Dentist", "Standup"), ordered.map { it.event.title })
    }

    @Test
    fun anEventInProgressIsStillUpcoming() {
        val ordered = CalendarWindow.upcoming(NOW).select(listOf(
            entry("Later", startsInHours = 2),
            entry("In progress", startsInHours = -1, durationHours = 2),
        ), limit = 10)

        assertEquals(listOf("In progress", "Later"), ordered.map { it.event.title })
    }

    @Test
    fun finishedEventsAreDropped() {
        val ordered = CalendarWindow.upcoming(NOW).select(listOf(
            entry("Finished", startsInHours = -5, durationHours = 1),
            entry("Later", startsInHours = 2),
        ), limit = 10)

        assertEquals(listOf("Later"), ordered.map { it.event.title })
    }

    @Test
    fun theLimitKeepsTheSoonestEvents() {
        val ordered = CalendarWindow.upcoming(NOW).select(listOf(
            entry("Third", startsInHours = 5),
            entry("First", startsInHours = 1),
            entry("Second", startsInHours = 3),
        ), limit = 2)

        assertEquals(listOf("First", "Second"), ordered.map { it.event.title })
    }
}
