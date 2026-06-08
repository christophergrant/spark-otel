package com.databrickslabs.otel.spark.host

import io.opentelemetry.api.common.Attributes

import java.util.concurrent.ConcurrentHashMap

/**
 * Records [[HostMetricsSnapshot]] values into OTel instruments, computing deltas
 * for counters between consecutive snapshots.
 *
 * Each source gets its own previous-snapshot entry to handle multiple executors
 * reporting from the same host.
 */
class HostMetricsRecorder(
    registry: HostMetricsRegistry,
    diskDetailedMetricsEnabled: Boolean = false,
    shuffleServiceDetailedMetricsEnabled: Boolean = false,
    executorExtendedMetricsEnabled: Boolean = false
) {

  private val SectorBytes = 512L
  private val prevSnapshots = new ConcurrentHashMap[String, HostMetricsSnapshot]()

  def record(snap: HostMetricsSnapshot): Unit = {
    recordDriver(snap)
  }

  def recordDriver(snap: HostMetricsSnapshot): Unit = {
    recordSnapshot(snap, utilizationEnabled = true)
  }

  def recordExecutor(snap: HostMetricsSnapshot): Unit = {
    recordSnapshot(snap, utilizationEnabled = executorExtendedMetricsEnabled)
  }

  private def recordSnapshot(snap: HostMetricsSnapshot, utilizationEnabled: Boolean): Unit = {
    val prev = prevSnapshots.put(snapshotKey(snap), snap)
    if (prev == null) return // first read — no deltas yet

    val hostAttrsBuilder = Attributes.builder().put("host.name", snap.hostname)
    Option(snap.sourceId).filter(_.nonEmpty).foreach { sourceId =>
      hostAttrsBuilder.put("spark.host.source.id", sourceId)
    }
    val hostAttrs = hostAttrsBuilder.build()

    recordCpu(prev, snap, hostAttrs, utilizationEnabled)
    recordMemory(snap, hostAttrs)
    recordSwapCounters(prev, snap, hostAttrs)
    recordDisks(prev, snap, hostAttrs)
    recordNetDevs(prev, snap, hostAttrs)
    recordTcp(prev, snap, hostAttrs)
    recordPsi(prev, snap, hostAttrs)
    recordLoad(snap, hostAttrs, utilizationEnabled)
    recordShuffleService(prev, snap, hostAttrs)
  }

  private def snapshotKey(snap: HostMetricsSnapshot): String =
    Option(snap.sourceId).filter(_.nonEmpty).getOrElse(snap.hostname)

  private def recordCpu(
      prev: HostMetricsSnapshot,
      curr: HostMetricsSnapshot,
      attrs: Attributes,
      utilizationEnabled: Boolean
  ): Unit = {
    for {
      p <- prev.cpu
      c <- curr.cpu
    } {
      val deltaTotal = (c.total - p.total).toDouble
      if (deltaTotal > 0) {
        def pct(field: CpuSnapshot => Long): Double =
          (field(c) - field(p)).toDouble / deltaTotal * 100.0

        registry.cpuIowait.set(pct(_.iowait), attrs)
        if (utilizationEnabled) {
          registry.cpuUser.set(pct(_.user), attrs)
          registry.cpuSystem.set(pct(_.system), attrs)
          registry.cpuIdle.set(pct(_.idle), attrs)
          registry.cpuSteal.set(pct(_.steal), attrs)
          registry.cpuSoftirq.set(pct(_.softirq), attrs)
          registry.cpuNice.set(pct(_.nice), attrs)
          registry.cpuUtilization.set(100.0 - pct(_.idle), attrs)
        }
      }
    }
  }

  private def recordMemory(snap: HostMetricsSnapshot, attrs: Attributes): Unit = {
    snap.memory.foreach { m =>
      registry.memoryTotal.set(m.totalBytes, attrs)
      registry.memoryAvailable.set(m.availableBytes, attrs)
      registry.memoryFree.set(m.freeBytes, attrs)
      registry.memoryCached.set(m.cachedBytes, attrs)
      registry.memoryBuffers.set(m.buffersBytes, attrs)
      registry.memoryDirty.set(m.dirtyBytes, attrs)
      registry.memoryWriteback.set(m.writebackBytes, attrs)
      registry.swapTotal.set(m.swapTotalBytes, attrs)
      registry.swapUsed.set(m.swapUsedBytes, attrs)
    }
  }

  private def recordSwapCounters(prev: HostMetricsSnapshot, curr: HostMetricsSnapshot, attrs: Attributes): Unit = {
    for {
      p <- prev.vmstat
      c <- curr.vmstat
    } {
      val deltaIn = c.pswpin - p.pswpin
      val deltaOut = c.pswpout - p.pswpout
      if (deltaIn > 0) registry.swapIn.add(deltaIn, attrs)
      if (deltaOut > 0) registry.swapOut.add(deltaOut, attrs)
    }
  }

  private def recordDisks(
      prev: HostMetricsSnapshot,
      curr: HostMetricsSnapshot,
      hostAttrs: Attributes
  ): Unit = {
    val prevByDev = prev.disks.map(d => d.device -> d).toMap
    val intervalMs = curr.timestampMs - prev.timestampMs
    val intervalSeconds = intervalMs.toDouble / 1000.0

    curr.disks.foreach { c =>
      prevByDev.get(c.device).foreach { p =>
        val attrs = Attributes.builder()
          .putAll(hostAttrs)
          .put("disk.device", c.device)
          .build()

        val deltaReadBytes = (c.sectorsRead - p.sectorsRead) * SectorBytes
        val deltaWriteBytes = (c.sectorsWritten - p.sectorsWritten) * SectorBytes
        val deltaReadOps = c.readsCompleted - p.readsCompleted
        val deltaWriteOps = c.writesCompleted - p.writesCompleted
        val deltaReadMerged = c.readsMerged - p.readsMerged
        val deltaWriteMerged = c.writesMerged - p.writesMerged
        val deltaReadMs = c.msReading - p.msReading
        val deltaWriteMs = c.msWriting - p.msWriting
        val deltaIoTime = c.msIo - p.msIo
        val deltaWeightedTime = c.msWeightedIo - p.msWeightedIo

        if (intervalMs > 0 && intervalSeconds > 0.0) {
          if (deltaReadBytes >= 0) {
            registry.diskReadBytesPerSecond.set(deltaReadBytes.toDouble / intervalSeconds, attrs)
          }
          if (deltaWriteBytes >= 0) {
            registry.diskWriteBytesPerSecond.set(deltaWriteBytes.toDouble / intervalSeconds, attrs)
          }
          if (deltaReadOps >= 0) {
            registry.diskReadIops.set(deltaReadOps.toDouble / intervalSeconds, attrs)
          }
          if (deltaWriteOps >= 0) {
            registry.diskWriteIops.set(deltaWriteOps.toDouble / intervalSeconds, attrs)
          }
          if (deltaReadOps > 0 && deltaReadMs >= 0) {
            registry.diskReadAwait.set(deltaReadMs.toDouble / deltaReadOps.toDouble, attrs)
          } else if (deltaReadOps == 0 && deltaReadMs >= 0) {
            registry.diskReadAwait.set(0.0, attrs)
          }
          if (deltaWriteOps > 0 && deltaWriteMs >= 0) {
            registry.diskWriteAwait.set(deltaWriteMs.toDouble / deltaWriteOps.toDouble, attrs)
          } else if (deltaWriteOps == 0 && deltaWriteMs >= 0) {
            registry.diskWriteAwait.set(0.0, attrs)
          }
          if (deltaWeightedTime >= 0) {
            registry.diskQueueDepth.set(deltaWeightedTime.toDouble / intervalMs.toDouble, attrs)
          }
          if (deltaIoTime >= 0) {
            val utilFraction = math.min(deltaIoTime.toDouble / intervalMs.toDouble, 1.0)
            registry.diskUtilizationPercent.set(utilFraction * 100.0, attrs)
            if (diskDetailedMetricsEnabled) {
              registry.diskUtilization.set(utilFraction, attrs)
            }
          }
        }

        if (diskDetailedMetricsEnabled) {
          if (deltaReadBytes > 0) registry.diskReadBytes.add(deltaReadBytes, attrs)
          if (deltaReadOps > 0) registry.diskReadOps.add(deltaReadOps, attrs)
          if (deltaReadMerged > 0) registry.diskReadMerged.add(deltaReadMerged, attrs)
          if (deltaWriteBytes > 0) registry.diskWriteBytes.add(deltaWriteBytes, attrs)
          if (deltaWriteOps > 0) registry.diskWriteOps.add(deltaWriteOps, attrs)
          if (deltaWriteMerged > 0) registry.diskWriteMerged.add(deltaWriteMerged, attrs)
          if (deltaIoTime > 0) registry.diskIoTime.add(deltaIoTime, attrs)
          if (deltaWeightedTime > 0) registry.diskIoWeightedTime.add(deltaWeightedTime, attrs)
          registry.diskIoInProgress.set(c.iosInProgress, attrs)
        }
      }
    }
  }

  private def recordNetDevs(prev: HostMetricsSnapshot, curr: HostMetricsSnapshot, hostAttrs: Attributes): Unit = {
    val prevByIface = prev.netDevs.map(n => n.interface -> n).toMap

    curr.netDevs.foreach { c =>
      prevByIface.get(c.interface).foreach { p =>
        val attrs = Attributes.builder()
          .putAll(hostAttrs)
          .put("network.interface.name", c.interface)
          .build()

        def addDelta(counter: io.opentelemetry.api.metrics.LongCounter, curr: Long, prev: Long): Unit = {
          val d = curr - prev
          if (d > 0) counter.add(d, attrs)
        }

        addDelta(registry.netRxBytes, c.rxBytes, p.rxBytes)
        addDelta(registry.netRxPackets, c.rxPackets, p.rxPackets)
        addDelta(registry.netRxErrors, c.rxErrors, p.rxErrors)
        addDelta(registry.netRxDrops, c.rxDrops, p.rxDrops)
        addDelta(registry.netTxBytes, c.txBytes, p.txBytes)
        addDelta(registry.netTxPackets, c.txPackets, p.txPackets)
        addDelta(registry.netTxErrors, c.txErrors, p.txErrors)
        addDelta(registry.netTxDrops, c.txDrops, p.txDrops)
      }
    }
  }

  private def recordTcp(prev: HostMetricsSnapshot, curr: HostMetricsSnapshot, attrs: Attributes): Unit = {
    for {
      p <- prev.tcp
      c <- curr.tcp
    } {
      val deltaIn = c.inSegs - p.inSegs
      val deltaOut = c.outSegs - p.outSegs
      val deltaRetrans = c.retransSegs - p.retransSegs
      if (deltaIn > 0) registry.tcpInSegs.add(deltaIn, attrs)
      if (deltaOut > 0) registry.tcpOutSegs.add(deltaOut, attrs)
      if (deltaRetrans > 0) registry.tcpRetransmits.add(deltaRetrans, attrs)
    }
  }

  private def recordPsi(prev: HostMetricsSnapshot, snap: HostMetricsSnapshot, attrs: Attributes): Unit = {
    val prevByResource = prev.psi.map(p => p.resource -> p).toMap

    snap.psi.foreach { psi =>
      psi.resource match {
        case "cpu" =>
          registry.psiCpuSomeAvg10.set(psi.some.avg10, attrs)
          registry.psiCpuSomeAvg60.set(psi.some.avg60, attrs)
          registry.psiCpuSomeAvg300.set(psi.some.avg300, attrs)
          psi.full.foreach { f =>
            registry.psiCpuFullAvg10.set(f.avg10, attrs)
            registry.psiCpuFullAvg60.set(f.avg60, attrs)
            registry.psiCpuFullAvg300.set(f.avg300, attrs)
          }
        case "memory" =>
          registry.psiMemorySomeAvg10.set(psi.some.avg10, attrs)
          registry.psiMemorySomeAvg60.set(psi.some.avg60, attrs)
          registry.psiMemorySomeAvg300.set(psi.some.avg300, attrs)
          psi.full.foreach { f =>
            registry.psiMemoryFullAvg10.set(f.avg10, attrs)
            registry.psiMemoryFullAvg60.set(f.avg60, attrs)
            registry.psiMemoryFullAvg300.set(f.avg300, attrs)
          }
        case "io" =>
          registry.psiIoSomeAvg10.set(psi.some.avg10, attrs)
          registry.psiIoSomeAvg60.set(psi.some.avg60, attrs)
          registry.psiIoSomeAvg300.set(psi.some.avg300, attrs)
          psi.full.foreach { f =>
            registry.psiIoFullAvg10.set(f.avg10, attrs)
            registry.psiIoFullAvg60.set(f.avg60, attrs)
            registry.psiIoFullAvg300.set(f.avg300, attrs)
          }
        case _ => // unknown resource, ignore
      }

      // PSI totals are monotonic counters — record deltas from previous snapshot
      prevByResource.get(psi.resource).foreach { prev =>
        def addDelta(counter: io.opentelemetry.api.metrics.LongCounter, curr: Long, prev: Long): Unit = {
          val d = curr - prev
          if (d > 0) counter.add(d, attrs)
        }

        psi.resource match {
          case "cpu" =>
            addDelta(registry.psiCpuSomeTotal, psi.some.total, prev.some.total)
            for { f <- psi.full; pf <- prev.full } addDelta(registry.psiCpuFullTotal, f.total, pf.total)
          case "memory" =>
            addDelta(registry.psiMemorySomeTotal, psi.some.total, prev.some.total)
            for { f <- psi.full; pf <- prev.full } addDelta(registry.psiMemoryFullTotal, f.total, pf.total)
          case "io" =>
            addDelta(registry.psiIoSomeTotal, psi.some.total, prev.some.total)
            for { f <- psi.full; pf <- prev.full } addDelta(registry.psiIoFullTotal, f.total, pf.total)
          case _ =>
        }
      }
    }
  }

  private def recordLoad(snap: HostMetricsSnapshot, attrs: Attributes, utilizationEnabled: Boolean): Unit = {
    if (utilizationEnabled) {
      snap.load.foreach { l =>
        registry.load1.set(l.load1, attrs)
        registry.load5.set(l.load5, attrs)
        registry.load15.set(l.load15, attrs)
        registry.processesRunning.set(l.runningProcesses.toLong, attrs)
        registry.processesTotal.set(l.totalProcesses.toLong, attrs)
      }
    }
  }

  private def recordShuffleService(
      prev: HostMetricsSnapshot,
      curr: HostMetricsSnapshot,
      hostAttrs: Attributes
  ): Unit = {
    curr.shuffleService.foreach { process =>
      val attrs = Attributes.builder()
        .putAll(hostAttrs)
        .put("process.pid", process.pid.toLong)
        .put("spark.shuffle.service.process.class", process.processClass)
        .build()

      registry.shuffleServiceMemoryRss.set(process.status.rssBytes, attrs)
      registry.shuffleServiceThreads.set(process.status.threadCount.toLong, attrs)
      registry.shuffleServiceOpenFds.set(process.openFileDescriptors, attrs)
      if (shuffleServiceDetailedMetricsEnabled) {
        registry.shuffleServiceMemoryVirtual.set(process.status.virtualBytes, attrs)
      }

      prev.shuffleService
        .filter(_.pid == process.pid)
        .foreach { previous =>
          val intervalMs = curr.timestampMs - prev.timestampMs
          val intervalSeconds = intervalMs.toDouble / 1000.0

          for {
            prevCpu <- prev.cpu
            currCpu <- curr.cpu
          } {
            val deltaHostCpu = currCpu.total - prevCpu.total
            val deltaProcessCpu = process.stat.cpuTotalJiffies - previous.stat.cpuTotalJiffies
            if (deltaHostCpu > 0 && deltaProcessCpu >= 0) {
              registry.shuffleServiceCpuUtilizationPercent
                .set(deltaProcessCpu.toDouble / deltaHostCpu.toDouble * 100.0, attrs)
            }
          }

          if (intervalMs > 0 && intervalSeconds > 0.0) {
            val deltaReadBytes = process.io.readBytes - previous.io.readBytes
            val deltaWriteBytes = process.io.writeBytes - previous.io.writeBytes

            if (deltaReadBytes >= 0) {
              registry.shuffleServiceReadBytesPerSecond.set(deltaReadBytes.toDouble / intervalSeconds, attrs)
            }
            if (deltaWriteBytes >= 0) {
              registry.shuffleServiceWriteBytesPerSecond.set(deltaWriteBytes.toDouble / intervalSeconds, attrs)
            }
          }

          if (shuffleServiceDetailedMetricsEnabled) {
            def addIfPositive(counter: io.opentelemetry.api.metrics.LongCounter, delta: Long): Unit = {
              if (delta > 0) counter.add(delta, attrs)
            }

            addIfPositive(registry.shuffleServiceIoReadBytes, process.io.readBytes - previous.io.readBytes)
            addIfPositive(registry.shuffleServiceIoWriteBytes, process.io.writeBytes - previous.io.writeBytes)
            addIfPositive(registry.shuffleServiceIoReadChars, process.io.rchar - previous.io.rchar)
            addIfPositive(registry.shuffleServiceIoWriteChars, process.io.wchar - previous.io.wchar)
            addIfPositive(registry.shuffleServiceIoReadSyscalls, process.io.syscr - previous.io.syscr)
            addIfPositive(registry.shuffleServiceIoWriteSyscalls, process.io.syscw - previous.io.syscw)
            addIfPositive(
              registry.shuffleServiceContextSwitchesVoluntary,
              process.status.voluntaryContextSwitches - previous.status.voluntaryContextSwitches
            )
            addIfPositive(
              registry.shuffleServiceContextSwitchesNonvoluntary,
              process.status.nonvoluntaryContextSwitches - previous.status.nonvoluntaryContextSwitches
            )
            addIfPositive(registry.shuffleServiceFaultsMinor, process.stat.minorFaults - previous.stat.minorFaults)
            addIfPositive(registry.shuffleServiceFaultsMajor, process.stat.majorFaults - previous.stat.majorFaults)
          }
        }
    }
  }
}
