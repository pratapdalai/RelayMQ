// Runs the RelayMQ broker as a Windows service. install.ps1 compiles this, with the compiler that is
// part of Windows, so that no program of somebody else's is needed to do it.
//
// A service has to be a program that answers the service manager, and java.exe is not one. This is
// that program: it starts the broker, keeps what it prints, starts it again when it fails, and has it
// close its log properly when the service is stopped.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Reflection;
using System.Runtime.InteropServices;
using System.ServiceProcess;
using System.Text;
using System.Threading;

[assembly: AssemblyTitle("RelayMQ service")]
[assembly: AssemblyProduct("RelayMQ")]

/// <summary>What the broker prints, in a file that does not grow for ever.</summary>
internal sealed class BrokerLog
{
    private const long Largest = 10 * 1024 * 1024;
    private const int Kept = 5;

    private readonly object gate = new object();
    private readonly string path;

    internal BrokerLog(string directory)
    {
        path = Path.Combine(directory, "relaymq.log");
    }

    /// <summary>A line that cannot be written is dropped: a full disk must not stop the broker from
    /// being read, since a broker whose output nobody takes stops at its next line.</summary>
    internal void Line(string text)
    {
        lock (gate)
        {
            try
            {
                FileInfo file = new FileInfo(path);
                if (file.Exists && file.Length > Largest)
                {
                    File.Delete(path + "." + Kept);
                    for (int i = Kept - 1; i >= 1; i--)
                    {
                        if (File.Exists(path + "." + i)) File.Move(path + "." + i, path + "." + (i + 1));
                    }
                    File.Move(path, path + ".1");
                }
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
            try
            {
                File.AppendAllText(path, text + Environment.NewLine, new UTF8Encoding(false));
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
    }
}

/// <summary>Starts the broker, and starts it again, until told to stop or until it will not start.</summary>
internal sealed class Supervisor
{
    /// <summary>What the broker exits with when it refuses its settings or its data.</summary>
    internal const int Refused = 2;

    private static readonly TimeSpan Pause = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan Patience = TimeSpan.FromSeconds(100);

    private readonly string java;
    private readonly string arguments;
    private readonly string directory;
    private readonly BrokerLog log;
    private readonly IntPtr job;
    private readonly object gate = new object();
    private readonly ManualResetEvent stopping = new ManualResetEvent(false);

    private Process broker;
    private volatile string lastLine = "";

    internal Supervisor(string java, string arguments, string directory, BrokerLog log)
    {
        this.java = java;
        this.arguments = arguments;
        this.directory = directory;
        this.log = log;
        job = Native.JobThatEndsWithUs();
    }

    internal string LastLine { get { return lastLine; } }

    /// <summary>Returns the status the broker refused to start with, or 0 once told to stop.</summary>
    internal int Run()
    {
        while (true)
        {
            Process started;
            lock (gate)
            {
                if (stopping.WaitOne(0)) return 0;
                // Inherited: a broker started by a program that ignores Ctrl-C ignores it too, and
                // Ctrl-C is how it is asked to stop.
                Native.SetConsoleCtrlHandler(IntPtr.Zero, false);
                started = Start();
                broker = started;
            }
            started.WaitForExit();
            int status = started.ExitCode;
            lock (gate)
            {
                broker = null;
            }
            started.Dispose();
            if (stopping.WaitOne(0)) return 0;
            log.Line("service: the broker stopped with status " + status);
            if (status == Refused) return Refused;
            if (stopping.WaitOne(Pause)) return 0;
            log.Line("service: starting it again");
        }
    }

    private Process Start()
    {
        ProcessStartInfo info = new ProcessStartInfo(java, arguments);
        info.WorkingDirectory = directory;
        info.UseShellExecute = false;
        info.CreateNoWindow = true;
        info.RedirectStandardOutput = true;
        info.RedirectStandardError = true;
        info.StandardOutputEncoding = Encoding.UTF8;
        info.StandardErrorEncoding = Encoding.UTF8;
        Process process = new Process();
        process.StartInfo = info;
        process.OutputDataReceived += Printed;
        process.ErrorDataReceived += Printed;
        process.Start();
        Native.AssignProcessToJobObject(job, process.Handle);
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        return process;
    }

    private void Printed(object sender, DataReceivedEventArgs e)
    {
        if (e.Data == null) return;
        if (e.Data.Length > 0) lastLine = e.Data;
        log.Line(e.Data);
    }

    /// <summary>Asks the broker to stop, which it takes as long over as its last writes need.</summary>
    internal void Stop()
    {
        Process running;
        int id = 0;
        lock (gate)
        {
            stopping.Set();
            running = broker;
            if (running != null) id = running.Id;
        }
        if (running == null) return;
        try
        {
            Native.PressCtrlC(id);
            using (Process waited = Process.GetProcessById(id))
            {
                if (!waited.WaitForExit((int)Patience.TotalMilliseconds))
                {
                    log.Line("service: the broker did not stop when asked, and has been ended");
                    waited.Kill();
                }
            }
        }
        catch (ArgumentException) { }          // it has gone already
        catch (InvalidOperationException) { }  // it went meanwhile
    }
}

internal static class Native
{
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AttachConsole(int processId);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool FreeConsole();
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GenerateConsoleCtrlEvent(int controlEvent, int processGroup);
    [DllImport("kernel32.dll", SetLastError = true)]
    internal static extern bool SetConsoleCtrlHandler(IntPtr handler, bool add);
    [DllImport("kernel32.dll", SetLastError = true)]
    internal static extern bool AssignProcessToJobObject(IntPtr job, IntPtr process);
    [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    private static extern IntPtr CreateJobObject(IntPtr attributes, string name);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetInformationJobObject(IntPtr job, int kind, ref ExtendedLimits limits,
                                                       int length);

    [StructLayout(LayoutKind.Sequential)]
    private struct BasicLimits
    {
        internal long PerProcessUserTimeLimit;
        internal long PerJobUserTimeLimit;
        internal uint LimitFlags;
        internal UIntPtr MinimumWorkingSetSize;
        internal UIntPtr MaximumWorkingSetSize;
        internal uint ActiveProcessLimit;
        internal UIntPtr Affinity;
        internal uint PriorityClass;
        internal uint SchedulingClass;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct ExtendedLimits
    {
        internal BasicLimits Basic;
        internal ulong ReadOperations, WriteOperations, OtherOperations;
        internal ulong ReadBytes, WriteBytes, OtherBytes;
        internal UIntPtr ProcessMemoryLimit, JobMemoryLimit, PeakProcessMemory, PeakJobMemory;
    }

    /// <summary>A job whose processes end when this one does, however it does. Otherwise a service
    /// that was killed would leave a broker behind, holding the port and the data its successor
    /// needs.</summary>
    internal static IntPtr JobThatEndsWithUs()
    {
        const int extendedLimitInformation = 9;
        const uint killOnJobClose = 0x2000;
        IntPtr job = CreateJobObject(IntPtr.Zero, null);
        ExtendedLimits limits = new ExtendedLimits();
        limits.Basic.LimitFlags = killOnJobClose;
        SetInformationJobObject(job, extendedLimitInformation, ref limits,
            Marshal.SizeOf(typeof(ExtendedLimits)));
        return job;
    }

    /// <summary>Ctrl-C to the console the broker has to itself. This process has to be attached to a
    /// console to do it, and so has to ignore the Ctrl-C itself.</summary>
    internal static void PressCtrlC(int processId)
    {
        FreeConsole();
        if (!AttachConsole(processId)) return;
        SetConsoleCtrlHandler(IntPtr.Zero, true);
        GenerateConsoleCtrlEvent(0, 0);
        FreeConsole();
    }
}

internal sealed class RelayMqService : ServiceBase
{
    private const int InvalidParameter = 87;

    private readonly Supervisor supervisor;
    private Thread thread;

    private RelayMqService(Supervisor supervisor)
    {
        this.supervisor = supervisor;
        ServiceName = "RelayMQ";
        CanStop = true;
        CanShutdown = true;
    }

    protected override void OnStart(string[] ignored)
    {
        thread = new Thread(Supervise);
        thread.Start();
    }

    private void Supervise()
    {
        try
        {
            if (supervisor.Run() == 0) return;
            EventLog.WriteEntry("The broker refused to start, and will not be started again until its"
                + " settings are put right: " + supervisor.LastLine, EventLogEntryType.Error);
        }
        catch (Exception e)
        {
            EventLog.WriteEntry("The broker could not be run: " + e.Message, EventLogEntryType.Error);
        }
        ExitCode = InvalidParameter;
        // On another thread, because stopping waits for this one.
        ThreadPool.QueueUserWorkItem(delegate { Stop(); });
    }

    protected override void OnStop()
    {
        RequestAdditionalTime((int)Supervisor.Patience.TotalMilliseconds + 10000);
        supervisor.Stop();
        thread.Join(TimeSpan.FromSeconds(10));
    }

    /// <summary>Windows is going down. Not OnStop, which asks for more time: that may only be asked for
    /// while the service is being stopped, and here it is still running, so that asking throws and the
    /// broker would never be told.</summary>
    protected override void OnShutdown()
    {
        supervisor.Stop();
        thread.Join(TimeSpan.FromSeconds(10));
    }

    private static int Main(string[] args)
    {
        Dictionary<string, string> given = new Dictionary<string, string>();
        for (int i = 0; i + 1 < args.Length; i += 2) given[args[i]] = args[i + 1];
        foreach (string needed in new string[] { "--java", "--home", "--config", "--logs" })
        {
            if (!given.ContainsKey(needed))
            {
                Console.Error.WriteLine("this is started by the service manager; see install.ps1");
                return 2;
            }
        }
        string options;
        given.TryGetValue("--options", out options);
        string arguments = options + " -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 -cp \""
            + Path.Combine(given["--home"], "lib") + "\\*\" com.relaymq.server.Launcher --config \""
            + given["--config"] + "\"";
        Supervisor supervisor = new Supervisor(given["--java"], arguments,
            Path.GetDirectoryName(given["--config"]), new BrokerLog(given["--logs"]));

        if (!given.ContainsKey("--until"))
        {
            Run(new RelayMqService(supervisor));
            return 0;
        }
        // Without the service manager, until a file appears: how this is tried where nobody may
        // install a service.
        int status = 0;
        Thread running = new Thread(delegate() { status = supervisor.Run(); });
        running.Start();
        while (running.IsAlive && !File.Exists(given["--until"])) Thread.Sleep(200);
        supervisor.Stop();
        running.Join();
        return status;
    }
}
