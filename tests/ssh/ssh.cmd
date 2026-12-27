@echo off
rem Runs Windows' ssh.exe with a test's own configuration file, and counts the connections.
if not "%~1"=="-V" echo connection>>"%YONDER_TEST_CONNECTIONS%"
if defined YONDER_TEST_REFUSE_AND_WAIT (
  if "%~1"=="-V" exit /b 0
  echo tester@devbox: Permission denied ^(publickey^).>&2
  "%SystemRoot%\System32\ping.exe" -n 20 127.0.0.1 >nul
  exit /b 255
)
rem Stands for an `ssh` that cannot use overlapped pipes.
if defined YONDER_TEST_REFUSE_OVERLAPPED if defined OPENSSH_STDIO_MODE exit /b 255
"%SystemRoot%\System32\OpenSSH\ssh.exe" -F "%YONDER_TEST_SSH_CONFIG%" %*
