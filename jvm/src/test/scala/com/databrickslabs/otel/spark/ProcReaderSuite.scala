package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.host._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class ProcReaderSuite extends AnyFunSuite with Matchers {

  // --- CPU ---

  test("parseCpu parses aggregate cpu line") {
    val lines = Seq(
      "cpu  10132153 290696 3084719 46828483 16683 0 25195 0 0 0",
      "cpu0 1393280 32966 572056 13343292 6130 0 17875 0 0 0"
    )
    val snap = ProcReader.parseCpu(lines)
    snap shouldBe defined
    snap.get.user shouldBe 10132153L
    snap.get.nice shouldBe 290696L
    snap.get.system shouldBe 3084719L
    snap.get.idle shouldBe 46828483L
    snap.get.iowait shouldBe 16683L
    snap.get.irq shouldBe 0L
    snap.get.softirq shouldBe 25195L
    snap.get.steal shouldBe 0L
    snap.get.total shouldBe (10132153L + 290696L + 3084719L + 46828483L + 16683L + 0L + 25195L + 0L)
  }

  test("parseCpu returns None for empty input") {
    ProcReader.parseCpu(Seq.empty) shouldBe None
  }

  test("parseCpu returns None for truncated line") {
    ProcReader.parseCpu(Seq("cpu  100 200 300")) shouldBe None
  }

  // --- Memory ---

  test("parseMemory parses /proc/meminfo") {
    val lines = Seq(
      "MemTotal:       16384000 kB",
      "MemFree:         2048000 kB",
      "MemAvailable:    8192000 kB",
      "Buffers:          512000 kB",
      "Cached:          4096000 kB",
      "SwapCached:       100000 kB",
      "Dirty:             10240 kB",
      "Writeback:          5120 kB",
      "SwapTotal:       2097152 kB",
      "SwapFree:        1048576 kB"
    )
    val snap = ProcReader.parseMemory(lines)
    snap shouldBe defined
    snap.get.totalBytes shouldBe 16384000L * 1024
    snap.get.freeBytes shouldBe 2048000L * 1024
    snap.get.availableBytes shouldBe 8192000L * 1024
    snap.get.cachedBytes shouldBe 4096000L * 1024
    snap.get.buffersBytes shouldBe 512000L * 1024
    snap.get.dirtyBytes shouldBe 10240L * 1024
    snap.get.writebackBytes shouldBe 5120L * 1024
    snap.get.swapTotalBytes shouldBe 2097152L * 1024
    snap.get.swapFreeBytes shouldBe 1048576L * 1024
    snap.get.swapUsedBytes shouldBe (2097152L - 1048576L) * 1024
  }

  test("parseMemory returns None when MemAvailable is missing") {
    val lines = Seq(
      "MemTotal:       16384000 kB",
      "MemFree:         2048000 kB"
    )
    ProcReader.parseMemory(lines) shouldBe None
  }

  // --- VmStat ---

  test("parseVmStat parses swap counters") {
    val lines = Seq(
      "nr_free_pages 262144",
      "pswpin 1234",
      "pswpout 5678",
      "pgfault 999999"
    )
    val snap = ProcReader.parseVmStat(lines)
    snap shouldBe defined
    snap.get.pswpin shouldBe 1234L
    snap.get.pswpout shouldBe 5678L
  }

  // --- Disk ---

  test("parseDiskStats parses real devices and filters partitions") {
    val lines = Seq(
      "   8       0 sda 12345 678 901234 5678 23456 789 567890 1234 0 3456 7890 0 0 0 0",
      "   8       1 sda1 1000 100 200000 300 400 50 60000 70 0 80 90 0 0 0 0",
      " 259       0 nvme0n1 50000 1000 800000 2000 60000 2000 900000 3000 5 4000 8000 0 0 0 0",
      "   7       0 loop0 100 0 200 10 0 0 0 0 0 10 10 0 0 0 0"
    )
    val snaps = ProcReader.parseDiskStats(lines, deviceFilter = None)
    snaps should have size 2
    snaps.map(_.device) should contain theSameElementsAs Seq("sda", "nvme0n1")

    val sda = snaps.find(_.device == "sda").get
    sda.readsCompleted shouldBe 12345L
    sda.readsMerged shouldBe 678L
    sda.sectorsRead shouldBe 901234L
    sda.writesCompleted shouldBe 23456L
    sda.writesMerged shouldBe 789L
    sda.sectorsWritten shouldBe 567890L
    sda.iosInProgress shouldBe 0L
    sda.msIo shouldBe 3456L
    sda.msWeightedIo shouldBe 7890L
  }

  test("parseDiskStats respects explicit device filter") {
    val lines = Seq(
      "   8       0 sda 100 0 200 10 300 0 400 10 0 10 20 0 0 0 0",
      " 259       0 nvme0n1 500 0 600 10 700 0 800 10 0 10 20 0 0 0 0"
    )
    val snaps = ProcReader.parseDiskStats(lines, deviceFilter = Some(Seq("nvme0n1")))
    snaps should have size 1
    snaps.head.device shouldBe "nvme0n1"
  }

  // --- Network ---

  test("parseNetDev parses interfaces and excludes lo by default") {
    val lines = Seq(
      "Inter-|   Receive                                                |  Transmit",
      " face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed",
      "    lo: 1000 100 0 0 0 0 0 0 2000 200 0 0 0 0 0 0",
      "  eth0: 5000000 40000 5 2 0 0 0 0 3000000 30000 1 0 0 0 0 0",
      "  eth1: 1000000 10000 0 0 0 0 0 0 500000 5000 0 0 0 0 0 0"
    )
    val snaps = ProcReader.parseNetDev(lines, interfaceFilter = None)
    snaps should have size 2
    snaps.map(_.interface) should contain theSameElementsAs Seq("eth0", "eth1")

    val eth0 = snaps.find(_.interface == "eth0").get
    eth0.rxBytes shouldBe 5000000L
    eth0.rxPackets shouldBe 40000L
    eth0.rxErrors shouldBe 5L
    eth0.rxDrops shouldBe 2L
    eth0.txBytes shouldBe 3000000L
    eth0.txPackets shouldBe 30000L
    eth0.txErrors shouldBe 1L
    eth0.txDrops shouldBe 0L
  }

  test("parseNetDev respects explicit interface filter") {
    val lines = Seq(
      "Inter-|   Receive",
      " face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed",
      "    lo: 1000 100 0 0 0 0 0 0 2000 200 0 0 0 0 0 0",
      "  eth0: 5000000 40000 5 2 0 0 0 0 3000000 30000 1 0 0 0 0 0"
    )
    val snaps = ProcReader.parseNetDev(lines, interfaceFilter = Some(Seq("lo")))
    snaps should have size 1
    snaps.head.interface shouldBe "lo"
  }

  // --- TCP SNMP ---

  test("parseTcpSnmp parses TCP segments and retransmits") {
    val lines = Seq(
      "Ip: Forwarding DefaultTTL InReceives InHdrErrors",
      "Ip: 1 64 123456 0",
      "Tcp: RtoAlgorithm RtoMin RtoMax MaxConn ActiveOpens PassiveOpens AttemptFails EstabResets CurrEstab InSegs OutSegs RetransSegs InErrs OutRsts InCsumErrors",
      "Tcp: 1 200 120000 -1 5000 3000 100 50 25 987654 876543 12345 0 100 0"
    )
    val snap = ProcReader.parseTcpSnmp(lines)
    snap shouldBe defined
    snap.get.inSegs shouldBe 987654L
    snap.get.outSegs shouldBe 876543L
    snap.get.retransSegs shouldBe 12345L
  }

  test("parseTcpSnmp returns None when Tcp section missing") {
    val lines = Seq(
      "Ip: Forwarding DefaultTTL",
      "Ip: 1 64"
    )
    ProcReader.parseTcpSnmp(lines) shouldBe None
  }

  // --- PSI ---

  test("parsePsi parses CPU pressure (some only, no full)") {
    val lines = Seq(
      "some avg10=1.50 avg60=2.30 avg300=0.80 total=123456"
    )
    val snap = ProcReader.parsePsi(lines, "cpu")
    snap shouldBe defined
    snap.get.resource shouldBe "cpu"
    snap.get.some.avg10 shouldBe 1.50
    snap.get.some.avg60 shouldBe 2.30
    snap.get.some.avg300 shouldBe 0.80
    snap.get.some.total shouldBe 123456L
    snap.get.full shouldBe None
  }

  test("parsePsi parses memory pressure with some and full") {
    val lines = Seq(
      "some avg10=0.00 avg60=0.10 avg300=0.50 total=50000",
      "full avg10=0.00 avg60=0.05 avg300=0.25 total=25000"
    )
    val snap = ProcReader.parsePsi(lines, "memory")
    snap shouldBe defined
    snap.get.some.avg10 shouldBe 0.0
    snap.get.full shouldBe defined
    snap.get.full.get.avg60 shouldBe 0.05
    snap.get.full.get.total shouldBe 25000L
  }

  test("parsePsi returns None for empty input") {
    ProcReader.parsePsi(Seq.empty, "io") shouldBe None
  }

  // --- Load ---

  test("parseLoadAvg parses /proc/loadavg") {
    val lines = Seq("1.25 0.75 0.50 3/456 12345")
    val snap = ProcReader.parseLoadAvg(lines)
    snap shouldBe defined
    snap.get.load1 shouldBe 1.25
    snap.get.load5 shouldBe 0.75
    snap.get.load15 shouldBe 0.50
    snap.get.runningProcesses shouldBe 3
    snap.get.totalProcesses shouldBe 456
  }

  test("parseLoadAvg returns None for empty input") {
    ProcReader.parseLoadAvg(Seq.empty) shouldBe None
  }

  // --- Process metrics ---

  test("parseProcessStatus parses rss, virtual memory, threads, and context switches") {
    val lines = Seq(
      "Name:\tjava",
      "VmSize:\t  1048576 kB",
      "VmRSS:\t   262144 kB",
      "Threads:\t48",
      "voluntary_ctxt_switches:\t123",
      "nonvoluntary_ctxt_switches:\t45"
    )

    val snap = ProcReader.parseProcessStatus(lines)
    snap shouldBe defined
    snap.get.rssBytes shouldBe 262144L * 1024
    snap.get.virtualBytes shouldBe 1048576L * 1024
    snap.get.threadCount shouldBe 48
    snap.get.voluntaryContextSwitches shouldBe 123L
    snap.get.nonvoluntaryContextSwitches shouldBe 45L
  }

  test("parseProcessIo parses raw process I/O counters") {
    val lines = Seq(
      "rchar: 1024",
      "wchar: 2048",
      "syscr: 16",
      "syscw: 32",
      "read_bytes: 4096",
      "write_bytes: 8192"
    )

    val snap = ProcReader.parseProcessIo(lines)
    snap shouldBe defined
    snap.get.rchar shouldBe 1024L
    snap.get.wchar shouldBe 2048L
    snap.get.syscr shouldBe 16L
    snap.get.syscw shouldBe 32L
    snap.get.readBytes shouldBe 4096L
    snap.get.writeBytes shouldBe 8192L
  }

  test("parseProcessStat parses faults and process cpu jiffies") {
    val line = "781 (java) S 1 1 1 0 -1 1077936128 50 0 2 0 100 20 0 0 20 0 48 0 123456 1048576 65536 18446744073709551615"

    val snap = ProcReader.parseProcessStat(line)
    snap shouldBe defined
    snap.get.minorFaults shouldBe 50L
    snap.get.majorFaults shouldBe 2L
    snap.get.cpuTotalJiffies shouldBe 120L
  }

  test("parseShuffleServiceProcessClass matches worker process with shuffle service enabled") {
    val workerMainClass = "org.apache.spark.deploy.worker.Worker"
    val args = Seq(
      "/usr/lib/jvm/zulu17-ca-amd64/bin/java",
      "-Dspark.shuffle.service.enabled=true",
      "-Dspark.shuffle.service.port=4048",
      workerMainClass
    )

    ProcReader.parseShuffleServiceProcessClass(args, port = 4048) shouldBe Some(workerMainClass)
  }

  test("parseShuffleServiceProcessClass rejects executor process even if shuffle port is present") {
    val args = Seq(
      "/usr/lib/jvm/zulu17-ca-amd64/bin/java",
      "-Dspark.shuffle.service.port=4048",
      "org.apache.spark.executor.CoarseGrainedExecutorBackend"
    )

    ProcReader.parseShuffleServiceProcessClass(args, port = 4048) shouldBe None
  }
}
