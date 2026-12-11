using System;
using System.ComponentModel;
using System.IO;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Windows.Forms;

[assembly: AssemblyTitle("MiniDM")]
[assembly: AssemblyProduct("MiniDM")]
[assembly: AssemblyDescription("MiniDM Download Manager")]

internal static class Launcher
{
    private const uint LoadLibrarySearchDllLoadDir = 0x00000100;
    private const uint LoadLibrarySearchDefaultDirs = 0x00001000;

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern IntPtr LoadLibraryEx(string path, IntPtr file, uint flags);

    [DllImport("kernel32.dll", CharSet = CharSet.Ansi, ExactSpelling = true, SetLastError = true)]
    private static extern IntPtr GetProcAddress(IntPtr module, string name);

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int PythonMain(int argc,
        [MarshalAs(UnmanagedType.LPArray, ArraySubType = UnmanagedType.LPWStr)] string[] argv);

    [STAThread]
    private static int Main(string[] args)
    {
        try
        {
            if (args.Length != 1 || !Path.IsPathRooted(args[0]))
                throw new ArgumentException("Start MiniDM with start_minidm.bat to select your Python installation.");

            string pythonDll = Path.GetFullPath(args[0]);
            IntPtr module = LoadLibraryEx(pythonDll, IntPtr.Zero,
                LoadLibrarySearchDllLoadDir | LoadLibrarySearchDefaultDirs);
            if (module == IntPtr.Zero)
                throw new Win32Exception(Marshal.GetLastWin32Error());

            IntPtr entryPoint = GetProcAddress(module, "Py_Main");
            if (entryPoint == IntPtr.Zero)
                throw new Win32Exception(Marshal.GetLastWin32Error());

            var runPython = (PythonMain)Marshal.GetDelegateForFunctionPointer(
                entryPoint, typeof(PythonMain));
            string python = Path.Combine(Path.GetDirectoryName(pythonDll), "pythonw.exe");
            string script = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "app.py");
            return runPython(2, new[] { python, script });
        }
        catch (Exception error)
        {
            MessageBox.Show(error.Message, "MiniDM", MessageBoxButtons.OK, MessageBoxIcon.Error);
            return 1;
        }
    }
}
