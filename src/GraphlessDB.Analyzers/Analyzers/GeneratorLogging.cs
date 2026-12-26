/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

#pragma warning disable RS1035 // Reason: this writes a log for debugging the generator, and only if it is given a file.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;

namespace GraphlessDB.Analyzers
{
    public static class GeneratorLogging
    {
        private static readonly List<string> s_logMessages = [];
        private static string? s_logFilePath;
        private static readonly object s_lock = new();

        public static void SetLoggingLevel(LoggingLevel level)
        {
            CurrentLevel = level;
        }

        public static void SetLogFilePath(string path)
        {
            s_logFilePath = path;
        }

        public static LoggingLevel CurrentLevel { get; private set; } = LoggingLevel.Info;

        public static void LogMessage(string message, LoggingLevel messageLogLevel = LoggingLevel.Info)
        {
            lock (s_lock)
            {
                if (s_logFilePath is null)
                {
                    return;
                }
                if (!File.Exists(s_logFilePath))
                {
                    File.WriteAllText(s_logFilePath, string.Empty);
                }
                if (messageLogLevel < CurrentLevel)
                {
                    return;
                }
                var logMessage = message + "\n";
                if (messageLogLevel > LoggingLevel.Info)
                {
                    logMessage = $"[{messageLogLevel} start]\n" + logMessage + $"[{messageLogLevel} end]\n\n";
                }
                if (!s_logMessages.Contains(logMessage))
                {
                    File.AppendAllText(s_logFilePath, logMessage);
                    s_logMessages.Add(logMessage);
                }
            }
        }

        public static void EndLogging()
        {
            if (File.Exists(s_logFilePath))
            {
                File.AppendAllText(s_logFilePath, $"[+] Logging ended at {GetDateTimeUtc()}\n");
            }
        }

        public static string GetDateTimeUtc()
        {
            return DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture);
        }
    }
}
