// Read only the host's seccomp records. Containers use a different PID namespace.
export async function seccompAuditSince(command, startedAt) {
  const since = `@${Math.floor(startedAt / 1000)}`;
  const sources = [
    ['dmesg', '--color=never', '--time-format=iso', '--since', since],
    ['journalctl', '--no-pager', '--output=short-iso-precise', '--since', since, '_TRANSPORT=audit'],
  ];
  const sections = await Promise.all(sources.map(async ([program, ...args]) => {
    let output;
    try {
      output = await command('sudo', ['-n', program, ...args]);
    } catch (sudoError) {
      try {
        output = await command(program, args);
      } catch (error) {
        const commandFailure = error => error.message.split('\n', 1)[0];
        return [`# ${program} unavailable`, `# ${commandFailure(sudoError)}`, `# ${commandFailure(error)}`];
      }
    }
    const records = output.split('\n').filter(line => /\b(?:type=1326|seccomp)\b/i.test(line));
    return [`# ${program}: ${records.length} seccomp records`, ...records];
  }));
  return [`# Host seccomp records since ${new Date(startedAt).toISOString()}`, ...sections.flat(), ''].join('\n');
}
