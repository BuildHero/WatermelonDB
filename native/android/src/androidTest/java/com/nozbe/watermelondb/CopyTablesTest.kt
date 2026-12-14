package com.nozbe.watermelondb

import android.content.Context
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import com.facebook.react.bridge.BridgeReactContext
import com.facebook.react.bridge.JavaOnlyArray
import com.facebook.react.bridge.Promise
import com.facebook.react.bridge.WritableMap
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

@RunWith(AndroidJUnit4::class)
class CopyTablesTest {
    private val context: Context = ApplicationProvider.getApplicationContext()
    private val drivers = mutableListOf<DatabaseDriver>()
    private val bridges = mutableListOf<DatabaseBridge>()

    private val tablesSql = (1..TABLE_COUNT).joinToString("\n") { "create table t$it (id text primary key, value text);" }
    private val tableNames = (1..TABLE_COUNT).map { "t$it" }

    @After
    fun tearDown() {
        bridges.forEach { it.invalidate() }
        bridges.clear()
        drivers.forEach { it.close() }
        drivers.clear()
    }

    private fun pathOf(name: String) = context.getDatabasePath("$name.db").path.replace("/databases", "")

    private fun makeSource(rowsPerTable: Int = 1): String {
        val name = "wmdb-copy-src-${System.nanoTime()}"
        val source = Database(name, context)
        source.transaction {
            tableNames.forEach { table ->
                source.execute("create table $table (id text primary key, value text)")
                for (row in 1..rowsPerTable) {
                    source.execute("insert into $table (id, value) values (?, ?)", arrayOf("$table-$row", "v$row"))
                }
            }
        }
        source.close()
        return pathOf(name)
    }

    private fun makeDestination(): DatabaseDriver {
        val driver = DatabaseDriver(context, "wmdb-copy-dest-${System.nanoTime()}", Schema(1, tablesSql))
        drivers.add(driver)
        return driver
    }

    private fun DatabaseDriver.rows(table: String) = getDatabase().count("select count(*) as count from $table")

    @Test
    fun copiesEveryTable() {
        val driver = makeDestination()

        driver.copyTables(tableNames, makeSource())

        tableNames.forEach { assertEquals(it, 1, driver.rows(it)) }
    }

    @Test
    fun cancelBetweenTablesRollsBackTheWholeCopyAndDetaches() {
        val driver = makeDestination()
        val source = makeSource()
        var checks = 0

        // Checks run before ATTACH, then before each table: this cancels just before the second table.
        val error = assertThrows(DatabaseDriver.CopyTablesCancelledException::class.java) {
            driver.copyTables(tableNames, source) { checks++ >= 2 }
        }

        assertTrue(error.message!!.contains("cancelled"))
        assertEquals(0, driver.rows("t1"))
        driver.copyTables(tableNames, source)
        assertEquals(1, driver.rows("t1"))
    }

    @Test
    fun cancelBeforeStartLeavesTheDatabaseUntouched() {
        val driver = makeDestination()
        driver.getDatabase().insertToLocalStorage("__watermelon_last_pulled_schema_version", "1")

        assertThrows(DatabaseDriver.CopyTablesCancelledException::class.java) {
            driver.copyTables(tableNames, makeSource()) { true }
        }

        assertEquals("1", driver.getDatabase().getFromLocalStorage("__watermelon_last_pulled_schema_version"))
    }

    @Test
    fun bridgeExportsTheOffThreadMarker() {
        assertEquals(true, makeBridge().getConstants()["copyTablesOffModulesThread"])
    }

    @Test
    fun bridgeCopiesOnItsOwnThread() {
        val bridge = makeBridge()
        val tag = connect(bridge)
        val promise = RecordingPromise()

        bridge.copyTables(tag, JavaOnlyArray.from(tableNames), makeSource(), promise)

        assertTrue(promise.settled.await(30, TimeUnit.SECONDS))
        assertNull(promise.message, promise.message)
        assertEquals(true, promise.value)
        assertEquals("WatermelonDB-copyTables", promise.settledOn)
    }

    @Test
    fun bridgeRejectsAnUnknownConnection() {
        val promise = RecordingPromise()

        makeBridge().copyTables(-1, JavaOnlyArray.from(tableNames), makeSource(), promise)

        assertEquals(0L, promise.settled.count)
        assertEquals("ConnectionNotFound", promise.code)
    }

    @Test(timeout = 60000)
    fun invalidateWaitsForAnInFlightCopyToSettle() {
        val bridge = makeBridge()
        val tag = connect(bridge)
        val source = makeSource(rowsPerTable = 2000)
        val promise = RecordingPromise()

        bridge.copyTables(tag, JavaOnlyArray.from(tableNames), source, promise)
        bridge.invalidate()
        bridges.remove(bridge)

        // Either the copy finished or it was cancelled and rolled back; it must not still hold the writer.
        assertEquals(0L, promise.settled.count)
        if (promise.value != true) assertTrue(promise.message, promise.message!!.contains("cancelled"))
    }

    private fun makeBridge() = DatabaseBridge(BridgeReactContext(context)).also { bridges.add(it) }

    private fun connect(bridge: DatabaseBridge): ConnectionTag {
        val tag = (System.nanoTime() % 1_000_000).toInt() + 1
        val promise = RecordingPromise()
        bridge.setUpWithSchema(tag, "wmdb-copy-bridge-${System.nanoTime()}", tablesSql, 1, promise)
        assertTrue(promise.settled.await(10, TimeUnit.SECONDS))
        assertNull(promise.message, promise.message)
        return tag
    }

    private class RecordingPromise : Promise {
        val settled = CountDownLatch(1)
        @Volatile var value: Any? = null
        @Volatile var code: String? = null
        @Volatile var message: String? = null
        @Volatile var settledOn: String? = null

        override fun resolve(value: Any?) {
            this.value = value
            settle()
        }

        private fun fail(code: String?, message: String?, throwable: Throwable?) {
            this.code = code
            this.message = message ?: throwable?.message ?: code
            settle()
        }

        private fun settle() {
            settledOn = Thread.currentThread().name
            settled.countDown()
        }

        override fun reject(code: String, message: String?) = fail(code, message, null)
        override fun reject(code: String, throwable: Throwable?) = fail(code, null, throwable)
        override fun reject(code: String, message: String?, throwable: Throwable?) = fail(code, message, throwable)
        override fun reject(throwable: Throwable) = fail(null, null, throwable)
        override fun reject(throwable: Throwable, userInfo: WritableMap) = fail(null, null, throwable)
        override fun reject(code: String, userInfo: WritableMap) = fail(code, null, null)
        override fun reject(code: String, throwable: Throwable?, userInfo: WritableMap) = fail(code, null, throwable)
        override fun reject(code: String, message: String?, userInfo: WritableMap) = fail(code, message, null)
        override fun reject(code: String?, message: String?, throwable: Throwable?, userInfo: WritableMap?) =
            fail(code, message, throwable)

        @Deprecated("Use reject(code, message)")
        override fun reject(message: String) = fail(null, message, null)
    }

    companion object {
        private const val TABLE_COUNT = 30
    }
}
