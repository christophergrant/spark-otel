package com.databrickslabs.otel.spark.host

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.ConcurrentHashMap

import scala.io.Source
import scala.util.Try

/**
 * Stateless parsers for Linux /proc pseudo-files.
 *
 * Each parse method accepts `Seq[String]` (lines) for testability.
 * The top-level `snapshot()` reads actual files and assembles a full snapshot.
 */
object ProcReader {

  /** Auto-detect regex for real disk devices (excludes loop, ram, partitions). */
  private val RealDiskPattern = """^(sd[a-z]+|nvme\d+n\d+|vd[a-z]+|xvd[a-z]+)$""".r
  private val ExternalShuffleServiceMainClass = "org.apache.spark.deploy.ExternalShuffleService"
  private val WorkerMainClass = "org.apache.spark.deploy.worker.Worker"
  private val ShuffleServiceEnabledArg = "-Dspark.shuffle.service.enabled=true"
  private val ShuffleServicePortArgPrefix = "-Dspark.shuffle.service.port="

  private case class ShuffleServiceProcessRef(pid: Int, processClass: String)

  private val shuffleServiceProcessCache = new ConcurrentHashMap[Int, ShuffleServiceProcessRef]()

  // --- CPU ---

  def parseCpu(lines: Seq[String]): Option[CpuSnapshot] = {
    lines.find(_.startsWith("cpu ")).flatMap { line =>
      val fields = line.stripPrefix("cpu").trim.split("\\s+").map(_.toLong)
      if (fields.length >= 8)
        Some(CpuSnapshot(
          user = fields(0), nice = fields(1), system = fields(2), idle = fields(3),
          iowait = fields(4), irq = fields(5), softirq = fields(6), steal = fields(7)
        ))
      else None
    }
  }

  // --- Memory ---

  def parseMemory(lines: Seq[String]): Option[MemorySnapshot] = {
    val map = lines.flatMap { line =>
      val parts = line.split(":")
      if (parts.length == 2) {
        val key = parts(0).trim
        val value = parts(1).trim.split("\\s+")(0).toLong
        val unit = parts(1).trim.split("\\s+").lift(1).getOrElse("")
        val bytes = if (unit.equalsIgnoreCase("kB")) value * 1024 else value
        Some(key -> bytes)
      } else None
    }.toMap

    for {
      total <- map.get("MemTotal")
      free <- map.get("MemFree")
      available <- map.get("MemAvailable")
    } yield MemorySnapshot(
      totalBytes = total,
      freeBytes = free,
      availableBytes = available,
      cachedBytes = map.getOrElse("Cached", 0L),
      buffersBytes = map.getOrElse("Buffers", 0L),
      dirtyBytes = map.getOrElse("Dirty", 0L),
      writebackBytes = map.getOrElse("Writeback", 0L),
      swapTotalBytes = map.getOrElse("SwapTotal", 0L),
      swapFreeBytes = map.getOrElse("SwapFree", 0L)
    )
  }

  // --- VmStat ---

  def parseVmStat(lines: Seq[String]): Option[VmStatSnapshot] = {
    val map = lines.flatMap { line =>
      val parts = line.split("\\s+")
      if (parts.length == 2) Try(parts(0) -> parts(1).toLong).toOption
      else None
    }.toMap

    for {
      pswpin <- map.get("pswpin")
      pswpout <- map.get("pswpout")
    } yield VmStatSnapshot(pswpin, pswpout)
  }

  // --- Disk ---

  def parseDiskStats(lines: Seq[String], deviceFilter: Option[Seq[String]]): Seq[DiskSnapshot] = {
    lines.flatMap { line =>
      val fields = line.trim.split("\\s+")
      if (fields.length >= 14) {
        val device = fields(2)
        val include = deviceFilter match {
          case Some(devs) => devs.contains(device)
          case None       => RealDiskPattern.findFirstIn(device).isDefined
        }
        if (include)
          Some(DiskSnapshot(
            device = device,
            readsCompleted = fields(3).toLong,
            readsMerged = fields(4).toLong,
            sectorsRead = fields(5).toLong,
            msReading = fields(6).toLong,
            writesCompleted = fields(7).toLong,
            writesMerged = fields(8).toLong,
            sectorsWritten = fields(9).toLong,
            msWriting = fields(10).toLong,
            iosInProgress = fields(11).toLong,
            msIo = fields(12).toLong,
            msWeightedIo = fields(13).toLong
          ))
        else None
      } else None
    }
  }

  // --- Network devices ---

  def parseNetDev(lines: Seq[String], interfaceFilter: Option[Seq[String]]): Seq[NetDevSnapshot] = {
    // Skip first two header lines
    lines.drop(2).flatMap { line =>
      val parts = line.split(":")
      if (parts.length == 2) {
        val iface = parts(0).trim
        val fields = parts(1).trim.split("\\s+").map(_.toLong)
        val include = interfaceFilter match {
          case Some(ifaces) => ifaces.contains(iface)
          case None         => iface != "lo"
        }
        if (include && fields.length >= 16)
          Some(NetDevSnapshot(
            interface = iface,
            rxBytes = fields(0), rxPackets = fields(1), rxErrors = fields(2), rxDrops = fields(3),
            txBytes = fields(8), txPackets = fields(9), txErrors = fields(10), txDrops = fields(11)
          ))
        else None
      } else None
    }
  }

  // --- TCP (from /proc/net/snmp) ---

  def parseTcpSnmp(lines: Seq[String]): Option[TcpSnapshot] = {
    // /proc/net/snmp has pairs of lines: header then values, for each protocol.
    // We need the Tcp section.
    val tcpPairs = lines.sliding(2).collect {
      case Seq(header, values) if header.startsWith("Tcp:") && !values.startsWith("Tcp: Rto") =>
        (header, values)
    }.toSeq

    // Actually, both lines start with "Tcp:". The first is headers, second is values.
    // Find the pair where the second line has numeric values.
    val tcpLines = lines.zipWithIndex.filter(_._1.startsWith("Tcp:"))
    if (tcpLines.length >= 2) {
      val headerFields = tcpLines(0)._1.stripPrefix("Tcp:").trim.split("\\s+")
      val valueFields = tcpLines(1)._1.stripPrefix("Tcp:").trim.split("\\s+")
      val map = headerFields.zip(valueFields).flatMap { case (h, v) =>
        Try(h -> v.toLong).toOption
      }.toMap

      for {
        inSegs <- map.get("InSegs")
        outSegs <- map.get("OutSegs")
        retrans <- map.get("RetransSegs")
      } yield TcpSnapshot(inSegs, outSegs, retrans)
    } else None
  }

  // --- PSI ---

  def parsePsi(lines: Seq[String], resource: String): Option[PsiSnapshot] = {
    def parseEntry(prefix: String): Option[PsiEntry] = {
      lines.find(_.startsWith(prefix)).flatMap { line =>
        val kvs = line.stripPrefix(prefix).trim.split("\\s+").flatMap { kv =>
          val parts = kv.split("=")
          if (parts.length == 2) Some(parts(0) -> parts(1)) else None
        }.toMap
        for {
          avg10 <- kvs.get("avg10").flatMap(v => Try(v.toDouble).toOption)
          avg60 <- kvs.get("avg60").flatMap(v => Try(v.toDouble).toOption)
          avg300 <- kvs.get("avg300").flatMap(v => Try(v.toDouble).toOption)
          total <- kvs.get("total").flatMap(v => Try(v.toLong).toOption)
        } yield PsiEntry(avg10, avg60, avg300, total)
      }
    }

    parseEntry("some").map { some =>
      PsiSnapshot(resource, some, parseEntry("full"))
    }
  }

  // --- Load ---

  def parseLoadAvg(lines: Seq[String]): Option[LoadSnapshot] = {
    lines.headOption.flatMap { line =>
      val fields = line.trim.split("\\s+")
      if (fields.length >= 5) {
        val procs = fields(3).split("/")
        if (procs.length == 2)
          Try(LoadSnapshot(
            load1 = fields(0).toDouble,
            load5 = fields(1).toDouble,
            load15 = fields(2).toDouble,
            runningProcesses = procs(0).toInt,
            totalProcesses = procs(1).toInt
          )).toOption
        else None
      } else None
    }
  }

  // --- Process snapshots (/proc/<pid>) ---

  def parseProcessStatus(lines: Seq[String]): Option[ProcessStatusSnapshot] = {
    val map = lines.flatMap { line =>
      val parts = line.split(":", 2)
      if (parts.length == 2) Some(parts(0).trim -> parts(1).trim) else None
    }.toMap

    def parseLong(key: String): Option[Long] =
      map.get(key).flatMap(v => Try(v.split("\\s+")(0).toLong).toOption)

    def parseBytes(key: String): Option[Long] =
      map.get(key).flatMap { raw =>
        val fields = raw.split("\\s+")
        Try(fields(0).toLong).toOption.map { value =>
          if (fields.lift(1).contains("kB")) value * 1024L else value
        }
      }

    for {
      rssBytes <- parseBytes("VmRSS")
      virtualBytes <- parseBytes("VmSize")
      threadCount <- parseLong("Threads").map(_.toInt)
    } yield ProcessStatusSnapshot(
      rssBytes = rssBytes,
      virtualBytes = virtualBytes,
      threadCount = threadCount,
      voluntaryContextSwitches = parseLong("voluntary_ctxt_switches").getOrElse(0L),
      nonvoluntaryContextSwitches = parseLong("nonvoluntary_ctxt_switches").getOrElse(0L)
    )
  }

  def parseProcessIo(lines: Seq[String]): Option[ProcessIoSnapshot] = {
    val map = lines.flatMap { line =>
      val parts = line.split(":", 2)
      if (parts.length == 2) Try(parts(0).trim -> parts(1).trim.toLong).toOption else None
    }.toMap

    for {
      rchar <- map.get("rchar")
      wchar <- map.get("wchar")
      syscr <- map.get("syscr")
      syscw <- map.get("syscw")
      readBytes <- map.get("read_bytes")
      writeBytes <- map.get("write_bytes")
    } yield ProcessIoSnapshot(
      rchar = rchar,
      wchar = wchar,
      syscr = syscr,
      syscw = syscw,
      readBytes = readBytes,
      writeBytes = writeBytes
    )
  }

  def parseProcessStat(line: String): Option[ProcessStatSnapshot] = {
    val closeParen = line.lastIndexOf(')')
    if (closeParen < 0 || closeParen + 2 >= line.length) return None

    val fields = line.substring(closeParen + 2).trim.split("\\s+")
    if (fields.length < 13) return None

    for {
      minorFaults <- Try(fields(7).toLong).toOption
      majorFaults <- Try(fields(9).toLong).toOption
      userJiffies <- Try(fields(11).toLong).toOption
      systemJiffies <- Try(fields(12).toLong).toOption
    } yield ProcessStatSnapshot(
      minorFaults = minorFaults,
      majorFaults = majorFaults,
      cpuTotalJiffies = userJiffies + systemJiffies
    )
  }

  def parseShuffleServiceProcessClass(cmdlineArgs: Seq[String], port: Int): Option[String] = {
    val processClass = if (cmdlineArgs.contains(ExternalShuffleServiceMainClass)) {
      Some(ExternalShuffleServiceMainClass)
    } else if (cmdlineArgs.contains(WorkerMainClass)) {
      Some(WorkerMainClass)
    } else {
      None
    }

    processClass.filter { cls =>
      val shuffleEnabled = cls == ExternalShuffleServiceMainClass || cmdlineArgs.contains(ShuffleServiceEnabledArg)
      val portMatches = cmdlineArgs
        .find(_.startsWith(ShuffleServicePortArgPrefix))
        .map(_.stripPrefix(ShuffleServicePortArgPrefix))
        .forall(_ == port.toString)
      shuffleEnabled && portMatches
    }
  }

  // --- Snapshot assembly ---

  private def readBytes(path: String): Option[Array[Byte]] =
    Try(Files.readAllBytes(Path.of(path))).toOption

  private def readLines(path: String): Option[Seq[String]] =
    Try {
      val src = Source.fromFile(path)
      try src.getLines().toSeq
      finally src.close()
    }.toOption

  private def readOpenFileDescriptorCount(pid: Int): Option[Long] =
    Try(Option(new File(s"/proc/$pid/fd").list()).map(_.length.toLong).getOrElse(0L)).toOption

  private def readProcessCmdline(pid: Int): Option[Seq[String]] =
    readBytes(s"/proc/$pid/cmdline")
      .map(bytes => new String(bytes, StandardCharsets.UTF_8).split('\u0000').toSeq.filter(_.nonEmpty))
      .filter(_.nonEmpty)

  private def readShuffleServiceProcessSnapshot(pid: Int, processClass: String): Option[ShuffleServiceProcessSnapshot] = {
    for {
      statusLines <- readLines(s"/proc/$pid/status")
      status <- parseProcessStatus(statusLines)
      ioLines <- readLines(s"/proc/$pid/io")
      io <- parseProcessIo(ioLines)
      statLine <- readLines(s"/proc/$pid/stat").flatMap(_.headOption)
      stat <- parseProcessStat(statLine)
      openFileDescriptors <- readOpenFileDescriptorCount(pid)
    } yield ShuffleServiceProcessSnapshot(
      pid = pid,
      processClass = processClass,
      status = status,
      io = io,
      stat = stat,
      openFileDescriptors = openFileDescriptors
    )
  }

  private def cachedShuffleServiceProcess(port: Int): Option[ShuffleServiceProcessRef] = {
    Option(shuffleServiceProcessCache.get(port)).filter { ref =>
      readProcessCmdline(ref.pid)
        .flatMap(parseShuffleServiceProcessClass(_, port))
        .contains(ref.processClass)
    }
  }

  private def resolveShuffleServiceProcess(port: Int): Option[ShuffleServiceProcessRef] = {
    cachedShuffleServiceProcess(port).orElse {
      Option(new File("/proc").listFiles()).getOrElse(Array.empty).iterator
        .filter(f => f.isDirectory && f.getName.forall(_.isDigit))
        .flatMap { f =>
          Try(f.getName.toInt).toOption.flatMap { pid =>
            readProcessCmdline(pid)
              .flatMap(parseShuffleServiceProcessClass(_, port))
              .map(processClass => ShuffleServiceProcessRef(pid = pid, processClass = processClass))
          }
        }
        .toSeq
        .sortBy(ref => (if (ref.processClass == ExternalShuffleServiceMainClass) 0 else 1, ref.pid))
        .headOption
        .map { ref =>
          shuffleServiceProcessCache.put(port, ref)
          ref
        }
    }
  }

  private def shuffleServiceSnapshot(port: Int): Option[ShuffleServiceProcessSnapshot] = {
    val cached = cachedShuffleServiceProcess(port)
    if (cached.isEmpty) shuffleServiceProcessCache.remove(port)

    cached
      .orElse(resolveShuffleServiceProcess(port))
      .flatMap(ref => readShuffleServiceProcessSnapshot(ref.pid, ref.processClass))
  }

  def snapshot(
      diskDeviceFilter: Option[Seq[String]] = None,
      netInterfaceFilter: Option[Seq[String]] = None,
      shuffleServiceEnabled: Boolean = false,
      shuffleServicePort: Int = 7337
  ): HostMetricsSnapshot = {
    val hostname = Try(java.net.InetAddress.getLocalHost.getHostName).getOrElse("unknown")

    HostMetricsSnapshot(
      hostname = hostname,
      timestampMs = System.currentTimeMillis(),
      cpu = readLines("/proc/stat").flatMap(parseCpu),
      memory = readLines("/proc/meminfo").flatMap(parseMemory),
      vmstat = readLines("/proc/vmstat").flatMap(parseVmStat),
      disks = readLines("/proc/diskstats").map(parseDiskStats(_, diskDeviceFilter)).getOrElse(Seq.empty),
      netDevs = readLines("/proc/net/dev").map(parseNetDev(_, netInterfaceFilter)).getOrElse(Seq.empty),
      tcp = readLines("/proc/net/snmp").flatMap(parseTcpSnmp),
      psi = Seq("cpu", "memory", "io").flatMap(r =>
        readLines(s"/proc/pressure/$r").flatMap(parsePsi(_, r))
      ),
      load = readLines("/proc/loadavg").flatMap(parseLoadAvg),
      shuffleService = if (shuffleServiceEnabled) shuffleServiceSnapshot(shuffleServicePort) else None
    )
  }
}
