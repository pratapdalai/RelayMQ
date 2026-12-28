@echo off
rem Prints a line for a RelayMQ user file: relaymq-passwd USER ROLE[,ROLE...]
rem
rem Run with no arguments for usage. The password is asked for, never taken from the command line.
rem   JAVA_HOME      the JVM to run, when set; otherwise java is taken from PATH. Needs Java 21.
rem   RELAYMQ_OPTS   extra JVM options, for example -Xmx2g
setlocal
set "RELAYMQ_HOME=%~dp0.."
rem Two lines and no parentheses: a JAVA_HOME under "Program Files (x86)" ends an if (...) block early.
set "JAVA_EXE=java"
if defined JAVA_HOME set "JAVA_EXE=%JAVA_HOME%\bin\java.exe"
"%JAVA_EXE%" %RELAYMQ_OPTS% -cp "%RELAYMQ_HOME%\lib\*" com.relaymq.server.security.PasswordTool %*
exit /b %ERRORLEVEL%
