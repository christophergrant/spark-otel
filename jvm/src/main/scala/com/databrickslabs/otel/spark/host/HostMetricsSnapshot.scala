package com.databrickslabs.otel.spark.host

/** Serializable snapshot classes sent from executors to the driver over Spark RPC. */

case class CpuSnapshot(
    user: Long,
    nice: Long,
    system: Long,
    idle: Long,
    iowait: Long,
    irq: Long,
    softirq: Long,
    steal: Long
) extends Serializable {
  def total: Long = user + nice + system + idle + iowait + irq + softirq + steal
}

case class MemorySnapshot(
    totalBytes: Long,
    freeBytes: Long,
    availableBytes: Long,
    cachedBytes: Long,
    buffersBytes: Long,
    dirtyBytes: Long,
    writebackBytes: Long,
    swapTotalBytes: Long,
    swapFreeBytes: Long
) extends Serializable {
  def swapUsedBytes: Long = swapTotalBytes - swapFreeBytes
}

case class VmStatSnapshot(
    pswpin: Long,
    pswpout: Long
) extends Serializable

case class DiskSnapshot(
    device: String,
    readsCompleted: Long,
    readsMerged: Long,
    sectorsRead: Long,
    msReading: Long,
    writesCompleted: Long,
    writesMerged: Long,
    sectorsWritten: Long,
    msWriting: Long,
    iosInProgress: Long,
    msIo: Long,
    msWeightedIo: Long
) extends Serializable

case class NetDevSnapshot(
    interface: String,
    rxBytes: Long,
    rxPackets: Long,
    rxErrors: Long,
    rxDrops: Long,
    txBytes: Long,
    txPackets: Long,
    txErrors: Long,
    txDrops: Long
) extends Serializable

case class TcpSnapshot(
    inSegs: Long,
    outSegs: Long,
    retransSegs: Long
) extends Serializable

case class PsiEntry(
    avg10: Double,
    avg60: Double,
    avg300: Double,
    total: Long
) extends Serializable

case class PsiSnapshot(
    resource: String,
    some: PsiEntry,
    full: Option[PsiEntry]
) extends Serializable

case class LoadSnapshot(
    load1: Double,
    load5: Double,
    load15: Double,
    runningProcesses: Int,
    totalProcesses: Int
) extends Serializable

case class ProcessStatusSnapshot(
    rssBytes: Long,
    virtualBytes: Long,
    threadCount: Int,
    voluntaryContextSwitches: Long,
    nonvoluntaryContextSwitches: Long
) extends Serializable

case class ProcessIoSnapshot(
    rchar: Long,
    wchar: Long,
    syscr: Long,
    syscw: Long,
    readBytes: Long,
    writeBytes: Long
) extends Serializable

case class ProcessStatSnapshot(
    minorFaults: Long,
    majorFaults: Long,
    cpuTotalJiffies: Long
) extends Serializable

case class ShuffleServiceProcessSnapshot(
    pid: Int,
    processClass: String,
    status: ProcessStatusSnapshot,
    io: ProcessIoSnapshot,
    stat: ProcessStatSnapshot,
    openFileDescriptors: Long
) extends Serializable

case class HostMetricsSnapshot(
    hostname: String,
    timestampMs: Long,
    cpu: Option[CpuSnapshot],
    memory: Option[MemorySnapshot],
    vmstat: Option[VmStatSnapshot],
    disks: Seq[DiskSnapshot],
    netDevs: Seq[NetDevSnapshot],
    tcp: Option[TcpSnapshot],
    psi: Seq[PsiSnapshot],
    load: Option[LoadSnapshot],
    shuffleService: Option[ShuffleServiceProcessSnapshot],
    sourceId: String = ""
) extends Serializable
