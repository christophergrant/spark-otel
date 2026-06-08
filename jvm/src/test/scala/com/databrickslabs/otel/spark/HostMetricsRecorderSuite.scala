package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.host._
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class HostMetricsRecorderSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _
  private var registry: HostMetricsRegistry = _
  private var recorder: HostMetricsRecorder = _

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
    registry = new HostMetricsRegistry(otel.setup.meter)
    recorder = new HostMetricsRecorder(registry)
  }

  private def baseSnapshot(
      hostname: String = "host-1",
      timestampMs: Long = 1000L,
      cpu: Option[CpuSnapshot] = None,
      memory: Option[MemorySnapshot] = None,
      vmstat: Option[VmStatSnapshot] = None,
      disks: Seq[DiskSnapshot] = Seq.empty,
      netDevs: Seq[NetDevSnapshot] = Seq.empty,
      tcp: Option[TcpSnapshot] = None,
      psi: Seq[PsiSnapshot] = Seq.empty,
      load: Option[LoadSnapshot] = None,
      shuffleService: Option[ShuffleServiceProcessSnapshot] = None,
      sourceId: String = ""
  ): HostMetricsSnapshot = HostMetricsSnapshot(
    hostname, timestampMs, cpu, memory, vmstat, disks, netDevs, tcp, psi, load, shuffleService, sourceId
  )

  private def shuffleServiceSnapshot(
      pid: Int = 781,
      processClass: String = "org.apache.spark.deploy.worker.Worker",
      cpuTotalJiffies: Long = 100L,
      rssBytes: Long = 1024L,
      virtualBytes: Long = 4096L,
      threadCount: Int = 8,
      openFileDescriptors: Long = 32L,
      rchar: Long = 1000L,
      wchar: Long = 2000L,
      syscr: Long = 10L,
      syscw: Long = 20L,
      readBytes: Long = 4096L,
      writeBytes: Long = 8192L,
      minorFaults: Long = 50L,
      majorFaults: Long = 2L,
      voluntaryContextSwitches: Long = 100L,
      nonvoluntaryContextSwitches: Long = 10L
  ): ShuffleServiceProcessSnapshot = ShuffleServiceProcessSnapshot(
    pid = pid,
    processClass = processClass,
    status = ProcessStatusSnapshot(
      rssBytes = rssBytes,
      virtualBytes = virtualBytes,
      threadCount = threadCount,
      voluntaryContextSwitches = voluntaryContextSwitches,
      nonvoluntaryContextSwitches = nonvoluntaryContextSwitches
    ),
    io = ProcessIoSnapshot(
      rchar = rchar,
      wchar = wchar,
      syscr = syscr,
      syscw = syscw,
      readBytes = readBytes,
      writeBytes = writeBytes
    ),
    stat = ProcessStatSnapshot(
      minorFaults = minorFaults,
      majorFaults = majorFaults,
      cpuTotalJiffies = cpuTotalJiffies
    ),
    openFileDescriptors = openFileDescriptors
  )

  private def findMetric(name: String) =
    otel.metricReader.collectAllMetrics().asScala.find(_.getName == name)

  test("first snapshot is skipped (no deltas), second produces CPU percentages") {
    val cpu1 = CpuSnapshot(user = 1000, nice = 0, system = 500, idle = 8000, iowait = 200, irq = 0, softirq = 100, steal = 200)
    val cpu2 = CpuSnapshot(user = 1100, nice = 0, system = 550, idle = 8800, iowait = 220, irq = 0, softirq = 110, steal = 220)

    recorder.record(baseSnapshot(cpu = Some(cpu1), timestampMs = 1000L))
    // First snapshot — no metrics
    val metricsAfterFirst = otel.metricReader.collectAllMetrics().asScala
    metricsAfterFirst.find(_.getName == "spark.host.cpu.user") shouldBe None

    recorder.record(baseSnapshot(cpu = Some(cpu2), timestampMs = 2000L))
    val cpuUser = findMetric("spark.host.cpu.user")
    cpuUser shouldBe defined

    val deltaTotal = (cpu2.total - cpu1.total).toDouble
    val expectedUser = (cpu2.user - cpu1.user).toDouble / deltaTotal * 100.0

    val point = cpuUser.get.getDoubleGaugeData.getPoints.asScala.head
    point.getValue shouldBe expectedUser +- 0.01
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("host.name")) shouldBe "host-1"
  }

  test("CPU utilization is 100 - idle%") {
    val cpu1 = CpuSnapshot(1000, 0, 500, 8000, 200, 0, 100, 200)
    val cpu2 = CpuSnapshot(1100, 0, 550, 8800, 220, 0, 110, 220)

    recorder.record(baseSnapshot(cpu = Some(cpu1)))
    recorder.record(baseSnapshot(cpu = Some(cpu2), timestampMs = 2000L))

    val utilMetric = findMetric("spark.host.cpu.utilization")
    utilMetric shouldBe defined

    val deltaTotal = (cpu2.total - cpu1.total).toDouble
    val idlePct = (cpu2.idle - cpu1.idle).toDouble / deltaTotal * 100.0
    val expectedUtil = 100.0 - idlePct

    val point = utilMetric.get.getDoubleGaugeData.getPoints.asScala.head
    point.getValue shouldBe expectedUtil +- 0.01
  }

  test("executor host metrics keep iowait and core disk gauges but drop extended CPU/load gauges by default") {
    val execRecorder = new HostMetricsRecorder(registry, executorExtendedMetricsEnabled = false)
    val cpu1 = CpuSnapshot(1000, 0, 500, 8000, 200, 0, 100, 200)
    val cpu2 = CpuSnapshot(1100, 0, 550, 8800, 220, 0, 110, 220)
    val disk1 = DiskSnapshot("sda", 1000, 100, 20000, 500, 2000, 200, 40000, 1000, 2, 1500, 3000)
    val disk2 = DiskSnapshot("sda", 1100, 110, 22000, 550, 2200, 220, 44000, 1100, 5, 1700, 3400)
    val load = LoadSnapshot(load1 = 2.5, load5 = 1.8, load15 = 1.2, runningProcesses = 5, totalProcesses = 300)

    execRecorder.recordExecutor(baseSnapshot(cpu = Some(cpu1), disks = Seq(disk1), load = Some(load), timestampMs = 1000L))
    execRecorder.recordExecutor(baseSnapshot(cpu = Some(cpu2), disks = Seq(disk2), load = Some(load), timestampMs = 2000L))

    findMetric("spark.host.cpu.iowait") shouldBe defined
    findMetric("spark.host.cpu.user") shouldBe None
    findMetric("spark.host.cpu.utilization") shouldBe None
    findMetric("spark.host.disk.read.iops") shouldBe defined
    findMetric("spark.host.disk.utilization_percent") shouldBe defined
    findMetric("spark.host.disk.utilization") shouldBe None
    findMetric("spark.host.load.1min") shouldBe None
  }

  test("executor host extended metrics are opt-in for CPU and load breakdowns") {
    val execRecorder = new HostMetricsRecorder(registry, executorExtendedMetricsEnabled = true)
    val cpu1 = CpuSnapshot(1000, 0, 500, 8000, 200, 0, 100, 200)
    val cpu2 = CpuSnapshot(1100, 0, 550, 8800, 220, 0, 110, 220)
    val disk1 = DiskSnapshot("sda", 1000, 100, 20000, 500, 2000, 200, 40000, 1000, 2, 1500, 3000)
    val disk2 = DiskSnapshot("sda", 1100, 110, 22000, 550, 2200, 220, 44000, 1100, 5, 1700, 3400)
    val load = LoadSnapshot(load1 = 2.5, load5 = 1.8, load15 = 1.2, runningProcesses = 5, totalProcesses = 300)

    execRecorder.recordExecutor(baseSnapshot(cpu = Some(cpu1), disks = Seq(disk1), load = Some(load), timestampMs = 1000L))
    execRecorder.recordExecutor(baseSnapshot(cpu = Some(cpu2), disks = Seq(disk2), load = Some(load), timestampMs = 2000L))

    findMetric("spark.host.cpu.user") shouldBe defined
    findMetric("spark.host.cpu.utilization") shouldBe defined
    findMetric("spark.host.disk.utilization_percent") shouldBe defined
    findMetric("spark.host.disk.utilization") shouldBe None
    findMetric("spark.host.load.1min") shouldBe defined
  }

  test("memory gauges are recorded from second snapshot") {
    val mem = MemorySnapshot(
      totalBytes = 16L * 1024 * 1024 * 1024,
      freeBytes = 2L * 1024 * 1024 * 1024,
      availableBytes = 8L * 1024 * 1024 * 1024,
      cachedBytes = 4L * 1024 * 1024 * 1024,
      buffersBytes = 512L * 1024 * 1024,
      dirtyBytes = 10L * 1024 * 1024,
      writebackBytes = 5L * 1024 * 1024,
      swapTotalBytes = 2L * 1024 * 1024 * 1024,
      swapFreeBytes = 1L * 1024 * 1024 * 1024
    )

    recorder.record(baseSnapshot(memory = Some(mem)))
    recorder.record(baseSnapshot(memory = Some(mem), timestampMs = 2000L))

    val total = findMetric("spark.host.memory.total")
    total shouldBe defined
    total.get.getLongGaugeData.getPoints.asScala.head.getValue shouldBe mem.totalBytes

    val swapUsed = findMetric("spark.host.memory.swap.used")
    swapUsed shouldBe defined
    swapUsed.get.getLongGaugeData.getPoints.asScala.head.getValue shouldBe mem.swapUsedBytes
  }

  test("disk core gauges are derived from interval deltas") {
    val disk1 = DiskSnapshot("sda", readsCompleted = 1000, readsMerged = 100, sectorsRead = 20000,
      msReading = 500, writesCompleted = 2000, writesMerged = 200, sectorsWritten = 40000,
      msWriting = 1000, iosInProgress = 2, msIo = 1500, msWeightedIo = 3000)
    val disk2 = DiskSnapshot("sda", readsCompleted = 1100, readsMerged = 110, sectorsRead = 22000,
      msReading = 550, writesCompleted = 2200, writesMerged = 220, sectorsWritten = 44000,
      msWriting = 1100, iosInProgress = 5, msIo = 1700, msWeightedIo = 3400)

    recorder.record(baseSnapshot(disks = Seq(disk1), timestampMs = 1000L))
    recorder.record(baseSnapshot(disks = Seq(disk2), timestampMs = 2000L))

    val readThroughput = findMetric("spark.host.disk.read.bytes_per_second")
    readThroughput shouldBe defined
    readThroughput.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe ((22000L - 20000L) * 512L).toDouble +- 0.01

    val writeIops = findMetric("spark.host.disk.write.iops")
    writeIops shouldBe defined
    writeIops.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 200.0 +- 0.01

    val readAwait = findMetric("spark.host.disk.read.await")
    readAwait shouldBe defined
    readAwait.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 0.5 +- 0.01

    val queueDepth = findMetric("spark.host.disk.queue.depth")
    queueDepth shouldBe defined
    queueDepth.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 0.4 +- 0.01

    val diskUtil = findMetric("spark.host.disk.utilization_percent")
    diskUtil shouldBe defined
    diskUtil.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 20.0 +- 0.01
  }

  test("disk attributes include device name") {
    val disk1 = DiskSnapshot("nvme0n1", 100, 10, 2000, 50, 200, 20, 4000, 100, 0, 150, 300)
    val disk2 = DiskSnapshot("nvme0n1", 200, 20, 4000, 100, 400, 40, 8000, 200, 1, 300, 600)

    recorder.record(baseSnapshot(disks = Seq(disk1), timestampMs = 1000L))
    recorder.record(baseSnapshot(disks = Seq(disk2), timestampMs = 2000L))

    val readIops = findMetric("spark.host.disk.read.iops")
    readIops shouldBe defined
    val point = readIops.get.getDoubleGaugeData.getPoints.asScala.head
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("disk.device")) shouldBe "nvme0n1"
  }

  test("detailed disk metrics are opt-in") {
    val detailedRecorder = new HostMetricsRecorder(registry, diskDetailedMetricsEnabled = true)
    val disk1 = DiskSnapshot("sda", readsCompleted = 1000, readsMerged = 100, sectorsRead = 20000,
      msReading = 500, writesCompleted = 2000, writesMerged = 200, sectorsWritten = 40000,
      msWriting = 1000, iosInProgress = 2, msIo = 1500, msWeightedIo = 3000)
    val disk2 = DiskSnapshot("sda", readsCompleted = 1100, readsMerged = 110, sectorsRead = 22000,
      msReading = 550, writesCompleted = 2200, writesMerged = 220, sectorsWritten = 44000,
      msWriting = 1100, iosInProgress = 5, msIo = 1700, msWeightedIo = 3400)

    detailedRecorder.record(baseSnapshot(disks = Seq(disk1), timestampMs = 1000L))
    detailedRecorder.record(baseSnapshot(disks = Seq(disk2), timestampMs = 2000L))

    findMetric("spark.host.disk.read.bytes").get.getLongSumData.getPoints.asScala.head.getValue shouldBe (22000L - 20000L) * 512L
    findMetric("spark.host.disk.write.ops").get.getLongSumData.getPoints.asScala.head.getValue shouldBe 200L
    findMetric("spark.host.disk.io.in_progress").get.getLongGaugeData.getPoints.asScala.head.getValue shouldBe 5L
    findMetric("spark.host.disk.utilization").get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 0.2 +- 0.01
  }

  test("shuffle-service core metrics are recorded with a small default set") {
    val hostCpu1 = CpuSnapshot(1000, 0, 500, 8000, 0, 0, 0, 0)
    val hostCpu2 = CpuSnapshot(1200, 0, 600, 9000, 0, 0, 0, 0)
    val process1 = shuffleServiceSnapshot(
      cpuTotalJiffies = 100L,
      rssBytes = 128L * 1024 * 1024,
      threadCount = 24,
      openFileDescriptors = 64L,
      readBytes = 4096L,
      writeBytes = 8192L
    )
    val process2 = shuffleServiceSnapshot(
      cpuTotalJiffies = 300L,
      rssBytes = 160L * 1024 * 1024,
      threadCount = 32,
      openFileDescriptors = 96L,
      readBytes = 16384L,
      writeBytes = 24576L
    )

    recorder.record(baseSnapshot(cpu = Some(hostCpu1), shuffleService = Some(process1), timestampMs = 1000L))
    recorder.record(baseSnapshot(cpu = Some(hostCpu2), shuffleService = Some(process2), timestampMs = 2000L))

    findMetric("spark.host.shuffle_service.cpu.utilization_percent")
      .get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 15.3846 +- 0.01
    findMetric("spark.host.shuffle_service.memory.rss")
      .get.getLongGaugeData.getPoints.asScala.head.getValue shouldBe 160L * 1024 * 1024
    findMetric("spark.host.shuffle_service.io.read.bytes_per_second")
      .get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 12288.0 +- 0.01
    findMetric("spark.host.shuffle_service.io.write.bytes_per_second")
      .get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 16384.0 +- 0.01
    findMetric("spark.host.shuffle_service.threads")
      .get.getLongGaugeData.getPoints.asScala.head.getValue shouldBe 32L
    val fdsPoint = findMetric("spark.host.shuffle_service.fds.open")
      .get.getLongGaugeData.getPoints.asScala.head
    fdsPoint.getValue shouldBe 96L
    fdsPoint.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("process.pid")) shouldBe 781L
    fdsPoint.getAttributes.get(
      io.opentelemetry.api.common.AttributeKey.stringKey("spark.shuffle.service.process.class")
    ) shouldBe "org.apache.spark.deploy.worker.Worker"

    findMetric("spark.host.shuffle_service.memory.virtual") shouldBe None
    findMetric("spark.host.shuffle_service.io.read.bytes") shouldBe None
  }

  test("shuffle-service detailed metrics are opt-in") {
    val detailedRecorder = new HostMetricsRecorder(registry, shuffleServiceDetailedMetricsEnabled = true)
    val hostCpu1 = CpuSnapshot(1000, 0, 500, 8000, 0, 0, 0, 0)
    val hostCpu2 = CpuSnapshot(1200, 0, 600, 9000, 0, 0, 0, 0)
    val process1 = shuffleServiceSnapshot(
      cpuTotalJiffies = 100L,
      virtualBytes = 512L * 1024 * 1024,
      rchar = 1000L,
      wchar = 2000L,
      syscr = 10L,
      syscw = 20L,
      readBytes = 4096L,
      writeBytes = 8192L,
      minorFaults = 50L,
      majorFaults = 2L,
      voluntaryContextSwitches = 100L,
      nonvoluntaryContextSwitches = 10L
    )
    val process2 = shuffleServiceSnapshot(
      cpuTotalJiffies = 300L,
      virtualBytes = 768L * 1024 * 1024,
      rchar = 6000L,
      wchar = 9000L,
      syscr = 25L,
      syscw = 32L,
      readBytes = 16384L,
      writeBytes = 24576L,
      minorFaults = 61L,
      majorFaults = 5L,
      voluntaryContextSwitches = 145L,
      nonvoluntaryContextSwitches = 17L
    )

    detailedRecorder.record(baseSnapshot(cpu = Some(hostCpu1), shuffleService = Some(process1), timestampMs = 1000L))
    detailedRecorder.record(baseSnapshot(cpu = Some(hostCpu2), shuffleService = Some(process2), timestampMs = 2000L))

    findMetric("spark.host.shuffle_service.memory.virtual")
      .get.getLongGaugeData.getPoints.asScala.head.getValue shouldBe 768L * 1024 * 1024
    findMetric("spark.host.shuffle_service.io.read.bytes")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 12288L
    findMetric("spark.host.shuffle_service.io.write.bytes")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 16384L
    findMetric("spark.host.shuffle_service.io.read.chars")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 5000L
    findMetric("spark.host.shuffle_service.io.write.chars")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 7000L
    findMetric("spark.host.shuffle_service.io.read.syscalls")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 15L
    findMetric("spark.host.shuffle_service.io.write.syscalls")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 12L
    findMetric("spark.host.shuffle_service.context_switches.voluntary")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 45L
    findMetric("spark.host.shuffle_service.context_switches.nonvoluntary")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 7L
    findMetric("spark.host.shuffle_service.faults.minor")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 11L
    findMetric("spark.host.shuffle_service.faults.major")
      .get.getLongSumData.getPoints.asScala.head.getValue shouldBe 3L
  }

  test("network counter deltas are computed per interface") {
    val net1 = NetDevSnapshot("eth0", rxBytes = 10000, rxPackets = 100, rxErrors = 0, rxDrops = 0,
      txBytes = 5000, txPackets = 50, txErrors = 0, txDrops = 0)
    val net2 = NetDevSnapshot("eth0", rxBytes = 15000, rxPackets = 150, rxErrors = 1, rxDrops = 0,
      txBytes = 8000, txPackets = 80, txErrors = 0, txDrops = 0)

    recorder.record(baseSnapshot(netDevs = Seq(net1), timestampMs = 1000L))
    recorder.record(baseSnapshot(netDevs = Seq(net2), timestampMs = 2000L))

    val rxBytes = findMetric("spark.host.net.rx.bytes")
    rxBytes shouldBe defined
    val point = rxBytes.get.getLongSumData.getPoints.asScala.head
    point.getValue shouldBe 5000L
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("network.interface.name")) shouldBe "eth0"

    val rxErrors = findMetric("spark.host.net.rx.errors")
    rxErrors shouldBe defined
    rxErrors.get.getLongSumData.getPoints.asScala.head.getValue shouldBe 1L
  }

  test("TCP counter deltas are computed") {
    val tcp1 = TcpSnapshot(inSegs = 100000, outSegs = 80000, retransSegs = 100)
    val tcp2 = TcpSnapshot(inSegs = 110000, outSegs = 90000, retransSegs = 150)

    recorder.record(baseSnapshot(tcp = Some(tcp1)))
    recorder.record(baseSnapshot(tcp = Some(tcp2), timestampMs = 2000L))

    val retrans = findMetric("spark.host.net.tcp.retransmits")
    retrans shouldBe defined
    retrans.get.getLongSumData.getPoints.asScala.head.getValue shouldBe 50L
  }

  test("load averages are recorded as gauges") {
    val load = LoadSnapshot(load1 = 2.5, load5 = 1.8, load15 = 1.2, runningProcesses = 5, totalProcesses = 300)

    recorder.record(baseSnapshot(load = Some(load)))
    recorder.record(baseSnapshot(load = Some(load), timestampMs = 2000L))

    val load1 = findMetric("spark.host.load.1min")
    load1 shouldBe defined
    load1.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 2.5

    val procs = findMetric("spark.host.load.processes.running")
    procs shouldBe defined
    procs.get.getLongGaugeData.getPoints.asScala.head.getValue shouldBe 5L
  }

  test("PSI gauges are recorded") {
    val cpuPsi = PsiSnapshot("cpu", PsiEntry(1.5, 2.3, 0.8, 123456), None)
    val memPsi = PsiSnapshot("memory", PsiEntry(0.0, 0.1, 0.5, 50000), Some(PsiEntry(0.0, 0.05, 0.25, 25000)))

    recorder.record(baseSnapshot(psi = Seq(cpuPsi, memPsi)))
    recorder.record(baseSnapshot(psi = Seq(cpuPsi, memPsi), timestampMs = 2000L))

    val cpuSome10 = findMetric("spark.host.psi.cpu.some.avg10")
    cpuSome10 shouldBe defined
    cpuSome10.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 1.5

    val memFull60 = findMetric("spark.host.psi.memory.full.avg60")
    memFull60 shouldBe defined
    memFull60.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 0.05
  }

  test("PSI totals are emitted as monotonic counter deltas") {
    val cpuPsi1 = PsiSnapshot("cpu", PsiEntry(1.0, 1.0, 1.0, 1000), Some(PsiEntry(0.5, 0.5, 0.5, 400)))
    val cpuPsi2 = PsiSnapshot("cpu", PsiEntry(1.2, 1.1, 1.0, 1300), Some(PsiEntry(0.6, 0.55, 0.5, 550)))

    val memPsi1 = PsiSnapshot("memory", PsiEntry(0.2, 0.2, 0.2, 2000), Some(PsiEntry(0.1, 0.1, 0.1, 1000)))
    val memPsi2 = PsiSnapshot("memory", PsiEntry(0.3, 0.25, 0.2, 2200), Some(PsiEntry(0.12, 0.1, 0.1, 1150)))

    val ioPsi1 = PsiSnapshot("io", PsiEntry(0.7, 0.6, 0.5, 3000), Some(PsiEntry(0.2, 0.2, 0.2, 1200)))
    val ioPsi2 = PsiSnapshot("io", PsiEntry(0.8, 0.7, 0.6, 3600), Some(PsiEntry(0.3, 0.25, 0.2, 1350)))

    recorder.record(baseSnapshot(psi = Seq(cpuPsi1, memPsi1, ioPsi1), timestampMs = 1000L))
    recorder.record(baseSnapshot(psi = Seq(cpuPsi2, memPsi2, ioPsi2), timestampMs = 2000L))

    findMetric("spark.host.psi.cpu.some.total").get.getLongSumData.getPoints.asScala.head.getValue shouldBe 300L
    findMetric("spark.host.psi.cpu.full.total").get.getLongSumData.getPoints.asScala.head.getValue shouldBe 150L
    findMetric("spark.host.psi.memory.some.total").get.getLongSumData.getPoints.asScala.head.getValue shouldBe 200L
    findMetric("spark.host.psi.memory.full.total").get.getLongSumData.getPoints.asScala.head.getValue shouldBe 150L
    findMetric("spark.host.psi.io.some.total").get.getLongSumData.getPoints.asScala.head.getValue shouldBe 600L
    findMetric("spark.host.psi.io.full.total").get.getLongSumData.getPoints.asScala.head.getValue shouldBe 150L
  }

  test("multiple hosts are tracked independently") {
    val cpu1a = CpuSnapshot(1000, 0, 500, 8000, 0, 0, 0, 0)
    val cpu1b = CpuSnapshot(1200, 0, 600, 8200, 0, 0, 0, 0)
    val cpu2a = CpuSnapshot(2000, 0, 1000, 7000, 0, 0, 0, 0)
    val cpu2b = CpuSnapshot(2100, 0, 1050, 7850, 0, 0, 0, 0)

    recorder.record(baseSnapshot(hostname = "exec-1", cpu = Some(cpu1a), timestampMs = 1000L))
    recorder.record(baseSnapshot(hostname = "exec-2", cpu = Some(cpu2a), timestampMs = 1000L))
    recorder.record(baseSnapshot(hostname = "exec-1", cpu = Some(cpu1b), timestampMs = 2000L))
    recorder.record(baseSnapshot(hostname = "exec-2", cpu = Some(cpu2b), timestampMs = 2000L))

    val cpuUser = findMetric("spark.host.cpu.user")
    cpuUser shouldBe defined

    val points = cpuUser.get.getDoubleGaugeData.getPoints.asScala.toSeq
    points should have size 2

    val exec1Point = points.find(_.getAttributes.get(
      io.opentelemetry.api.common.AttributeKey.stringKey("host.name")) == "exec-1").get
    val exec2Point = points.find(_.getAttributes.get(
      io.opentelemetry.api.common.AttributeKey.stringKey("host.name")) == "exec-2").get

    // exec-1: deltaUser=200, deltaTotal=500 => 40%
    exec1Point.getValue shouldBe 40.0 +- 0.01
    // exec-2: deltaUser=100, deltaTotal=1000 => 10%
    exec2Point.getValue shouldBe 10.0 +- 0.01
  }

  test("multiple sources on the same host keep independent delta state") {
    val cpuA1 = CpuSnapshot(1000, 0, 500, 8000, 0, 0, 0, 0)
    val cpuA2 = CpuSnapshot(1200, 0, 600, 8200, 0, 0, 0, 0)
    val cpuB1 = CpuSnapshot(4000, 0, 1000, 5000, 0, 0, 0, 0)

    recorder.record(baseSnapshot(hostname = "worker-1", sourceId = "executor-a", cpu = Some(cpuA1), timestampMs = 1000L))
    recorder.record(baseSnapshot(hostname = "worker-1", sourceId = "executor-b", cpu = Some(cpuB1), timestampMs = 1000L))
    recorder.record(baseSnapshot(hostname = "worker-1", sourceId = "executor-a", cpu = Some(cpuA2), timestampMs = 2000L))

    val cpuUser = findMetric("spark.host.cpu.user")
    cpuUser shouldBe defined

    val points = cpuUser.get.getDoubleGaugeData.getPoints.asScala.toSeq
    points should have size 1
    points.head.getValue shouldBe 40.0 +- 0.01
    points.head.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("host.name")) shouldBe "worker-1"
  }

  test("swap counter deltas from vmstat") {
    val vs1 = VmStatSnapshot(pswpin = 100, pswpout = 200)
    val vs2 = VmStatSnapshot(pswpin = 150, pswpout = 350)

    recorder.record(baseSnapshot(vmstat = Some(vs1)))
    recorder.record(baseSnapshot(vmstat = Some(vs2), timestampMs = 2000L))

    val swapIn = findMetric("spark.host.memory.swap.in")
    swapIn shouldBe defined
    swapIn.get.getLongSumData.getPoints.asScala.head.getValue shouldBe 50L

    val swapOut = findMetric("spark.host.memory.swap.out")
    swapOut shouldBe defined
    swapOut.get.getLongSumData.getPoints.asScala.head.getValue shouldBe 150L
  }
}
