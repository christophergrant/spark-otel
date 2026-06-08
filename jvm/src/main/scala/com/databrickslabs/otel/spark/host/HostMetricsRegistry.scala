package com.databrickslabs.otel.spark.host

import io.opentelemetry.api.metrics._

/** OTel instruments for host-level metrics and optional worker-side shuffle-service process metrics. */
class HostMetricsRegistry(meter: Meter) {

  // --- CPU (8 gauges) ---

  val cpuUser: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.user")
    .setDescription("CPU user time percentage").setUnit("%").build()
  val cpuSystem: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.system")
    .setDescription("CPU system time percentage").setUnit("%").build()
  val cpuIdle: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.idle")
    .setDescription("CPU idle time percentage").setUnit("%").build()
  val cpuIowait: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.iowait")
    .setDescription("CPU iowait time percentage").setUnit("%").build()
  val cpuSteal: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.steal")
    .setDescription("CPU steal time percentage").setUnit("%").build()
  val cpuSoftirq: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.softirq")
    .setDescription("CPU softirq time percentage").setUnit("%").build()
  val cpuNice: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.nice")
    .setDescription("CPU nice time percentage").setUnit("%").build()
  val cpuUtilization: DoubleGauge = meter.gaugeBuilder("spark.host.cpu.utilization")
    .setDescription("CPU utilization (1 - idle) percentage").setUnit("%").build()

  // --- Memory (7 gauges) ---

  val memoryTotal: LongGauge = meter.gaugeBuilder("spark.host.memory.total")
    .setDescription("Total physical memory").setUnit("By").ofLongs().build()
  val memoryAvailable: LongGauge = meter.gaugeBuilder("spark.host.memory.available")
    .setDescription("Available memory").setUnit("By").ofLongs().build()
  val memoryFree: LongGauge = meter.gaugeBuilder("spark.host.memory.free")
    .setDescription("Free memory").setUnit("By").ofLongs().build()
  val memoryCached: LongGauge = meter.gaugeBuilder("spark.host.memory.cached")
    .setDescription("Page cache memory").setUnit("By").ofLongs().build()
  val memoryBuffers: LongGauge = meter.gaugeBuilder("spark.host.memory.buffers")
    .setDescription("Buffer memory").setUnit("By").ofLongs().build()
  val memoryDirty: LongGauge = meter.gaugeBuilder("spark.host.memory.dirty")
    .setDescription("Dirty pages awaiting writeback").setUnit("By").ofLongs().build()
  val memoryWriteback: LongGauge = meter.gaugeBuilder("spark.host.memory.writeback")
    .setDescription("Memory being actively written back to disk").setUnit("By").ofLongs().build()

  // --- Swap (4 instruments: 2 gauges + 2 counters) ---

  val swapTotal: LongGauge = meter.gaugeBuilder("spark.host.memory.swap.total")
    .setDescription("Total swap space").setUnit("By").ofLongs().build()
  val swapUsed: LongGauge = meter.gaugeBuilder("spark.host.memory.swap.used")
    .setDescription("Used swap space").setUnit("By").ofLongs().build()
  val swapIn: LongCounter = meter.counterBuilder("spark.host.memory.swap.in")
    .setDescription("Pages swapped in (cumulative)").build()
  val swapOut: LongCounter = meter.counterBuilder("spark.host.memory.swap.out")
    .setDescription("Pages swapped out (cumulative)").build()

  // --- Disk I/O core metrics (8 gauges per device) ---

  val diskReadIops: DoubleGauge = meter.gaugeBuilder("spark.host.disk.read.iops")
    .setDescription("Disk read IOPS over the collection interval").setUnit("1/s").build()
  val diskWriteIops: DoubleGauge = meter.gaugeBuilder("spark.host.disk.write.iops")
    .setDescription("Disk write IOPS over the collection interval").setUnit("1/s").build()
  val diskReadBytesPerSecond: DoubleGauge = meter.gaugeBuilder("spark.host.disk.read.bytes_per_second")
    .setDescription("Disk read throughput over the collection interval").setUnit("By/s").build()
  val diskWriteBytesPerSecond: DoubleGauge = meter.gaugeBuilder("spark.host.disk.write.bytes_per_second")
    .setDescription("Disk write throughput over the collection interval").setUnit("By/s").build()
  val diskReadAwait: DoubleGauge = meter.gaugeBuilder("spark.host.disk.read.await")
    .setDescription("Average disk read latency over the collection interval").setUnit("ms").build()
  val diskWriteAwait: DoubleGauge = meter.gaugeBuilder("spark.host.disk.write.await")
    .setDescription("Average disk write latency over the collection interval").setUnit("ms").build()
  val diskQueueDepth: DoubleGauge = meter.gaugeBuilder("spark.host.disk.queue.depth")
    .setDescription("Average outstanding disk I/O queue depth over the collection interval").setUnit("1").build()
  val diskUtilizationPercent: DoubleGauge = meter.gaugeBuilder("spark.host.disk.utilization_percent")
    .setDescription("Disk utilization over the collection interval").setUnit("%").build()

  // --- Disk I/O detailed metrics (9 instruments per device) ---

  val diskReadBytes: LongCounter = meter.counterBuilder("spark.host.disk.read.bytes")
    .setDescription("Bytes read from disk").setUnit("By").build()
  val diskReadOps: LongCounter = meter.counterBuilder("spark.host.disk.read.ops")
    .setDescription("Read operations completed").build()
  val diskReadMerged: LongCounter = meter.counterBuilder("spark.host.disk.read.merged")
    .setDescription("Read operations merged").build()
  val diskWriteBytes: LongCounter = meter.counterBuilder("spark.host.disk.write.bytes")
    .setDescription("Bytes written to disk").setUnit("By").build()
  val diskWriteOps: LongCounter = meter.counterBuilder("spark.host.disk.write.ops")
    .setDescription("Write operations completed").build()
  val diskWriteMerged: LongCounter = meter.counterBuilder("spark.host.disk.write.merged")
    .setDescription("Write operations merged").build()
  val diskIoTime: LongCounter = meter.counterBuilder("spark.host.disk.io.time")
    .setDescription("Time spent doing I/O").setUnit("ms").build()
  val diskIoWeightedTime: LongCounter = meter.counterBuilder("spark.host.disk.io.weighted_time")
    .setDescription("Weighted time spent doing I/O").setUnit("ms").build()
  val diskIoInProgress: LongGauge = meter.gaugeBuilder("spark.host.disk.io.in_progress")
    .setDescription("I/O operations currently in progress").ofLongs().build()
  val diskUtilization: DoubleGauge = meter.gaugeBuilder("spark.host.disk.utilization")
    .setDescription("Disk utilization (fraction of time doing I/O)").setUnit("1").build()

  // --- Shuffle-service process core metrics (6 instruments) ---

  val shuffleServiceCpuUtilizationPercent: DoubleGauge =
    meter.gaugeBuilder("spark.host.shuffle_service.cpu.utilization_percent")
      .setDescription("Shuffle-service process CPU utilization as a percentage of host CPU capacity")
      .setUnit("%")
      .build()
  val shuffleServiceMemoryRss: LongGauge =
    meter.gaugeBuilder("spark.host.shuffle_service.memory.rss")
      .setDescription("Shuffle-service process resident memory")
      .setUnit("By")
      .ofLongs()
      .build()
  val shuffleServiceReadBytesPerSecond: DoubleGauge =
    meter.gaugeBuilder("spark.host.shuffle_service.io.read.bytes_per_second")
      .setDescription("Shuffle-service process physical read throughput over the collection interval")
      .setUnit("By/s")
      .build()
  val shuffleServiceWriteBytesPerSecond: DoubleGauge =
    meter.gaugeBuilder("spark.host.shuffle_service.io.write.bytes_per_second")
      .setDescription("Shuffle-service process physical write throughput over the collection interval")
      .setUnit("By/s")
      .build()
  val shuffleServiceThreads: LongGauge =
    meter.gaugeBuilder("spark.host.shuffle_service.threads")
      .setDescription("Shuffle-service process thread count")
      .ofLongs()
      .build()
  val shuffleServiceOpenFds: LongGauge =
    meter.gaugeBuilder("spark.host.shuffle_service.fds.open")
      .setDescription("Shuffle-service process open file descriptors")
      .ofLongs()
      .build()

  // --- Shuffle-service process detailed metrics (11 instruments) ---

  val shuffleServiceMemoryVirtual: LongGauge =
    meter.gaugeBuilder("spark.host.shuffle_service.memory.virtual")
      .setDescription("Shuffle-service process virtual memory size")
      .setUnit("By")
      .ofLongs()
      .build()
  val shuffleServiceIoReadBytes: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.io.read.bytes")
      .setDescription("Shuffle-service process physical bytes read")
      .setUnit("By")
      .build()
  val shuffleServiceIoWriteBytes: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.io.write.bytes")
      .setDescription("Shuffle-service process physical bytes written")
      .setUnit("By")
      .build()
  val shuffleServiceIoReadChars: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.io.read.chars")
      .setDescription("Shuffle-service process bytes returned by read-like syscalls")
      .setUnit("By")
      .build()
  val shuffleServiceIoWriteChars: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.io.write.chars")
      .setDescription("Shuffle-service process bytes passed to write-like syscalls")
      .setUnit("By")
      .build()
  val shuffleServiceIoReadSyscalls: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.io.read.syscalls")
      .setDescription("Shuffle-service process read-like syscalls")
      .build()
  val shuffleServiceIoWriteSyscalls: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.io.write.syscalls")
      .setDescription("Shuffle-service process write-like syscalls")
      .build()
  val shuffleServiceContextSwitchesVoluntary: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.context_switches.voluntary")
      .setDescription("Shuffle-service process voluntary context switches")
      .build()
  val shuffleServiceContextSwitchesNonvoluntary: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.context_switches.nonvoluntary")
      .setDescription("Shuffle-service process nonvoluntary context switches")
      .build()
  val shuffleServiceFaultsMinor: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.faults.minor")
      .setDescription("Shuffle-service process minor page faults")
      .build()
  val shuffleServiceFaultsMajor: LongCounter =
    meter.counterBuilder("spark.host.shuffle_service.faults.major")
      .setDescription("Shuffle-service process major page faults")
      .build()

  // --- Network per-interface (8 counters) ---

  val netRxBytes: LongCounter = meter.counterBuilder("spark.host.net.rx.bytes")
    .setDescription("Network bytes received").setUnit("By").build()
  val netRxPackets: LongCounter = meter.counterBuilder("spark.host.net.rx.packets")
    .setDescription("Network packets received").build()
  val netRxErrors: LongCounter = meter.counterBuilder("spark.host.net.rx.errors")
    .setDescription("Network receive errors").build()
  val netRxDrops: LongCounter = meter.counterBuilder("spark.host.net.rx.drops")
    .setDescription("Network receive drops").build()
  val netTxBytes: LongCounter = meter.counterBuilder("spark.host.net.tx.bytes")
    .setDescription("Network bytes transmitted").setUnit("By").build()
  val netTxPackets: LongCounter = meter.counterBuilder("spark.host.net.tx.packets")
    .setDescription("Network packets transmitted").build()
  val netTxErrors: LongCounter = meter.counterBuilder("spark.host.net.tx.errors")
    .setDescription("Network transmit errors").build()
  val netTxDrops: LongCounter = meter.counterBuilder("spark.host.net.tx.drops")
    .setDescription("Network transmit drops").build()

  // --- TCP system-wide (3 counters) ---

  val tcpInSegs: LongCounter = meter.counterBuilder("spark.host.net.tcp.in_segs")
    .setDescription("TCP segments received").build()
  val tcpOutSegs: LongCounter = meter.counterBuilder("spark.host.net.tcp.out_segs")
    .setDescription("TCP segments sent").build()
  val tcpRetransmits: LongCounter = meter.counterBuilder("spark.host.net.tcp.retransmits")
    .setDescription("TCP segments retransmitted").build()

  // --- PSI (24 instruments: 18 gauges + 6 counters) ---
  // {cpu,memory,io} x {some,full} x {avg10,avg60,avg300} = 18 gauges
  // {cpu,memory,io} x {some,full} x total = 6 counters

  val psiCpuSomeAvg10: DoubleGauge = meter.gaugeBuilder("spark.host.psi.cpu.some.avg10")
    .setDescription("CPU pressure some avg10").setUnit("%").build()
  val psiCpuSomeAvg60: DoubleGauge = meter.gaugeBuilder("spark.host.psi.cpu.some.avg60")
    .setDescription("CPU pressure some avg60").setUnit("%").build()
  val psiCpuSomeAvg300: DoubleGauge = meter.gaugeBuilder("spark.host.psi.cpu.some.avg300")
    .setDescription("CPU pressure some avg300").setUnit("%").build()
  val psiCpuSomeTotal: LongCounter = meter.counterBuilder("spark.host.psi.cpu.some.total")
    .setDescription("CPU pressure some total stall time").setUnit("us").build()
  val psiCpuFullAvg10: DoubleGauge = meter.gaugeBuilder("spark.host.psi.cpu.full.avg10")
    .setDescription("CPU pressure full avg10").setUnit("%").build()
  val psiCpuFullAvg60: DoubleGauge = meter.gaugeBuilder("spark.host.psi.cpu.full.avg60")
    .setDescription("CPU pressure full avg60").setUnit("%").build()
  val psiCpuFullAvg300: DoubleGauge = meter.gaugeBuilder("spark.host.psi.cpu.full.avg300")
    .setDescription("CPU pressure full avg300").setUnit("%").build()
  val psiCpuFullTotal: LongCounter = meter.counterBuilder("spark.host.psi.cpu.full.total")
    .setDescription("CPU pressure full total stall time").setUnit("us").build()

  val psiMemorySomeAvg10: DoubleGauge = meter.gaugeBuilder("spark.host.psi.memory.some.avg10")
    .setDescription("Memory pressure some avg10").setUnit("%").build()
  val psiMemorySomeAvg60: DoubleGauge = meter.gaugeBuilder("spark.host.psi.memory.some.avg60")
    .setDescription("Memory pressure some avg60").setUnit("%").build()
  val psiMemorySomeAvg300: DoubleGauge = meter.gaugeBuilder("spark.host.psi.memory.some.avg300")
    .setDescription("Memory pressure some avg300").setUnit("%").build()
  val psiMemorySomeTotal: LongCounter = meter.counterBuilder("spark.host.psi.memory.some.total")
    .setDescription("Memory pressure some total stall time").setUnit("us").build()
  val psiMemoryFullAvg10: DoubleGauge = meter.gaugeBuilder("spark.host.psi.memory.full.avg10")
    .setDescription("Memory pressure full avg10").setUnit("%").build()
  val psiMemoryFullAvg60: DoubleGauge = meter.gaugeBuilder("spark.host.psi.memory.full.avg60")
    .setDescription("Memory pressure full avg60").setUnit("%").build()
  val psiMemoryFullAvg300: DoubleGauge = meter.gaugeBuilder("spark.host.psi.memory.full.avg300")
    .setDescription("Memory pressure full avg300").setUnit("%").build()
  val psiMemoryFullTotal: LongCounter = meter.counterBuilder("spark.host.psi.memory.full.total")
    .setDescription("Memory pressure full total stall time").setUnit("us").build()

  val psiIoSomeAvg10: DoubleGauge = meter.gaugeBuilder("spark.host.psi.io.some.avg10")
    .setDescription("IO pressure some avg10").setUnit("%").build()
  val psiIoSomeAvg60: DoubleGauge = meter.gaugeBuilder("spark.host.psi.io.some.avg60")
    .setDescription("IO pressure some avg60").setUnit("%").build()
  val psiIoSomeAvg300: DoubleGauge = meter.gaugeBuilder("spark.host.psi.io.some.avg300")
    .setDescription("IO pressure some avg300").setUnit("%").build()
  val psiIoSomeTotal: LongCounter = meter.counterBuilder("spark.host.psi.io.some.total")
    .setDescription("IO pressure some total stall time").setUnit("us").build()
  val psiIoFullAvg10: DoubleGauge = meter.gaugeBuilder("spark.host.psi.io.full.avg10")
    .setDescription("IO pressure full avg10").setUnit("%").build()
  val psiIoFullAvg60: DoubleGauge = meter.gaugeBuilder("spark.host.psi.io.full.avg60")
    .setDescription("IO pressure full avg60").setUnit("%").build()
  val psiIoFullAvg300: DoubleGauge = meter.gaugeBuilder("spark.host.psi.io.full.avg300")
    .setDescription("IO pressure full avg300").setUnit("%").build()
  val psiIoFullTotal: LongCounter = meter.counterBuilder("spark.host.psi.io.full.total")
    .setDescription("IO pressure full total stall time").setUnit("us").build()

  // --- Load (5 gauges) ---

  val load1: DoubleGauge = meter.gaugeBuilder("spark.host.load.1min")
    .setDescription("1-minute load average").build()
  val load5: DoubleGauge = meter.gaugeBuilder("spark.host.load.5min")
    .setDescription("5-minute load average").build()
  val load15: DoubleGauge = meter.gaugeBuilder("spark.host.load.15min")
    .setDescription("15-minute load average").build()
  val processesRunning: LongGauge = meter.gaugeBuilder("spark.host.load.processes.running")
    .setDescription("Number of running processes").ofLongs().build()
  val processesTotal: LongGauge = meter.gaugeBuilder("spark.host.load.processes.total")
    .setDescription("Total number of processes").ofLongs().build()
}
