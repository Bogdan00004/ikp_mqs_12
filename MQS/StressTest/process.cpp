// process.cpp - pokretanje procesa sa preusmerenim izlazom i ocitavanje njihovog stanja (Windows)
#include "process.h"
#include <stdio.h>
#include <string.h>
#include <psapi.h>
#include <tlhelp32.h>

#pragma comment(lib, "psapi.lib")

constexpr int MAX_COMMAND_LINE = 1024;

bool child_start(ChildProcess* child, const char* commandLine, const char* outputPath, bool withInput)
{
    *child = {};
    child->process = INVALID_HANDLE_VALUE;
    child->inputWrite = INVALID_HANDLE_VALUE;

    SECURITY_ATTRIBUTES inheritable = {};
    inheritable.nLength = sizeof(inheritable);
    inheritable.bInheritHandle = TRUE;

    HANDLE output = CreateFileA(outputPath, GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE, &inheritable,
        CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
    if (output == INVALID_HANDLE_VALUE)
        return false;

    HANDLE inputRead = INVALID_HANDLE_VALUE;
    HANDLE inputWrite = INVALID_HANDLE_VALUE;
    if (withInput) {
        if (!CreatePipe(&inputRead, &inputWrite, &inheritable, 0)) {
            CloseHandle(output);
            return false;
        }
        SetHandleInformation(inputWrite, HANDLE_FLAG_INHERIT, 0);   // dete ne sme da nasledi kraj za pisanje
    }
    else {
        inputRead = CreateFileA("NUL", GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE, &inheritable, OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL, NULL);
        if (inputRead == INVALID_HANDLE_VALUE) {
            CloseHandle(output);
            return false;
        }
    }

    STARTUPINFOA startup = {};
    startup.cb = sizeof(startup);
    startup.dwFlags = STARTF_USESTDHANDLES;
    startup.hStdInput = inputRead;
    startup.hStdOutput = output;
    startup.hStdError = output;

    char command[MAX_COMMAND_LINE] = {};            // CreateProcess moze da menja bafer
    snprintf(command, sizeof(command), "%s", commandLine);

    PROCESS_INFORMATION info = {};
    BOOL created = CreateProcessA(NULL, command, NULL, NULL, TRUE, 0, NULL, NULL, &startup, &info);
    CloseHandle(output);
    CloseHandle(inputRead);
    if (!created) {
        if (inputWrite != INVALID_HANDLE_VALUE)
            CloseHandle(inputWrite);
        return false;
    }
    CloseHandle(info.hThread);
    child->process = info.hProcess;
    child->inputWrite = inputWrite;
    child->pid = info.dwProcessId;
    return true;
}

bool child_wait(const ChildProcess& child, DWORD timeoutMs, DWORD* exitCode)
{
    if (child.process == INVALID_HANDLE_VALUE || child.process == NULL)
        return true;
    if (WaitForSingleObject(child.process, timeoutMs) != WAIT_OBJECT_0)
        return false;
    if (exitCode != NULL && !GetExitCodeProcess(child.process, exitCode))
        *exitCode = (DWORD)-1;
    return true;
}

bool child_send_enter(ChildProcess* child)
{
    if (child->inputWrite == INVALID_HANDLE_VALUE)
        return false;
    DWORD written = 0;
    return WriteFile(child->inputWrite, "\r\n", 2, &written, NULL) && written == 2;
}

void child_kill(ChildProcess* child)
{
    if (child->process != INVALID_HANDLE_VALUE && child->process != NULL) {
        TerminateProcess(child->process, 1);
        WaitForSingleObject(child->process, 5000);
    }
}

void child_release(ChildProcess* child)
{
    if (child->inputWrite != INVALID_HANDLE_VALUE && child->inputWrite != NULL)
        CloseHandle(child->inputWrite);
    if (child->process != INVALID_HANDLE_VALUE && child->process != NULL)
        CloseHandle(child->process);
    child->inputWrite = INVALID_HANDLE_VALUE;
    child->process = INVALID_HANDLE_VALUE;
}

bool process_stats(const ChildProcess& child, ProcessStats* out)
{
    *out = {};
    PROCESS_MEMORY_COUNTERS_EX memory = {};
    memory.cb = sizeof(memory);
    if (!GetProcessMemoryInfo(child.process, (PROCESS_MEMORY_COUNTERS*)&memory, sizeof(memory)))
        return false;
    out->privateBytes = (long long)memory.PrivateUsage;

    DWORD handles = 0;
    if (GetProcessHandleCount(child.process, &handles))
        out->handles = (int)handles;

    FILETIME created = {};
    FILETIME exited = {};
    FILETIME kernel = {};
    FILETIME user = {};
    if (GetProcessTimes(child.process, &created, &exited, &kernel, &user)) {
        ULARGE_INTEGER k = {};
        ULARGE_INTEGER u = {};
        k.LowPart = kernel.dwLowDateTime;
        k.HighPart = kernel.dwHighDateTime;
        u.LowPart = user.dwLowDateTime;
        u.HighPart = user.dwHighDateTime;
        out->cpuMs = (long long)((k.QuadPart + u.QuadPart) / 10000ULL);   // jedinica je 100 ns
    }

    HANDLE snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
    if (snapshot != INVALID_HANDLE_VALUE) {
        PROCESSENTRY32 entry = {};
        entry.dwSize = sizeof(entry);
        bool more = Process32First(snapshot, &entry) != FALSE;
        while (more) {
            if (entry.th32ProcessID == child.pid) {
                out->threads = (int)entry.cntThreads;
                break;
            }
            more = Process32Next(snapshot, &entry) != FALSE;
        }
        CloseHandle(snapshot);
    }
    return true;
}

bool read_text_file(const char* path, char* buf, int cap)
{
    FILE* f = fopen(path, "rb");
    if (f == NULL)
        return false;
    size_t n = fread(buf, 1, (size_t)cap - 1, f);
    buf[n] = '\0';
    fclose(f);
    return true;
}