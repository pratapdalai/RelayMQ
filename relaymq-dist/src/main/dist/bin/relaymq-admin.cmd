@echo off
rem The RelayMQ administration CLI.
rem
rem Arguments are passed straight through; --help lists them.
rem   JAVA_HOME      the JVM to run, when set; otherwise java is taken from PATH. Needs Java 21.
rem   RELAYMQ_OPTS   extra JVM options, for example -Xmx2g
setlocal
set "RELAYMQ_HOME=%~dp0.."
rem Two lines and no parentheses: a JAVA_HOME under "Program Files (x86)" ends an if (...) block early.
set "JAVA_EXE=java"
if defined JAVA_HOME set "JAVA_EXE=%JAVA_HOME%\bin\java.exe"
"%JAVA_EXE%" %RELAYMQ_OPTS% -cp "%RELAYMQ_HOME%\lib\*" com.relaymq.client.admin.AdminCli %*
exit /b %ERRORLEVEL%
