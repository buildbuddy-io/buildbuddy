import { git } from "../../proto/git_ts_proto";
import { github } from "../../proto/github_ts_proto";
import { build } from "../../proto/remote_execution_ts_proto";
import { runner } from "../../proto/runner_ts_proto";
import SETUP_CLAUDE_COMMAND from "../../tools/agents/claude/setup";
import SETUP_CODEX_COMMAND from "../../tools/agents/codex/setup";
import error_service from "../errors/error_service";
import InvocationModel from "../invocation/invocation_model";
import rpcService from "../service/rpc_service";

const DEFAULT_CONTAINER_IMAGE = "docker://gcr.io/flame-public/rbe-ubuntu24-04:latest";

export const REMOTE_RUNNER_AGENTS = [
  { id: "claude", name: "Claude", apiKeyEnvVar: "ANTHROPIC_API_KEY" },
  { id: "codex", name: "Codex", apiKeyEnvVar: "CODEX_API_KEY" },
] as const;

export type RemoteRunnerAgent = (typeof REMOTE_RUNNER_AGENTS)[number]["id"];
export const DEFAULT_REMOTE_RUNNER_AGENT: RemoteRunnerAgent = "codex";

export function getRemoteRunnerAgentConfig(agent: RemoteRunnerAgent) {
  return REMOTE_RUNNER_AGENTS.find((config) => config.id === agent)!;
}

const SETUP_AGENT_COMMANDS: Record<RemoteRunnerAgent, string> = {
  claude: SETUP_CLAUDE_COMMAND,
  codex: SETUP_CODEX_COMMAND,
};

// Returns the value of the given platform property, matching the name
// case-insensitively like the server does.
function getPlatformProp(platformProps: Map<string, string>, name: string): string | undefined {
  for (const [key, value] of platformProps) {
    if (key.toLowerCase() === name.toLowerCase()) {
      return value;
    }
  }
  return undefined;
}

function isDarwin(platformProps: Map<string, string>): boolean {
  const os = getPlatformProp(platformProps, "OSFamily")?.trim().toLowerCase();
  return os === "darwin" || os === "macos";
}

export async function supportsRemoteRun(repoUrl: string): Promise<boolean> {
  const rsp = await rpcService.service.getLinkedGitHubRepos(new github.GetLinkedReposRequest());
  return rsp.repos.some((repo) => repo.repoUrl === repoUrl);
}

export function triggerRemoteRun(
  invocationModel: InvocationModel,
  command: string,
  autoOpenChild: boolean,
  platformProps: Map<string, string> | null,
  runnerFlags: string[],
  name: string,
  agent?: RemoteRunnerAgent
) {
  command = command.replaceAll(/--[a-zA-Z_]+='\<REDACTED\>'/g, "");
  let execProps: build.bazel.remote.execution.v2.Platform.Property[] = [];

  if (!platformProps) {
    platformProps = new Map<string, string>();
  }

  if (getPlatformProp(platformProps, "container-image") === undefined && !isDarwin(platformProps)) {
    platformProps.set("container-image", DEFAULT_CONTAINER_IMAGE);
  }

  for (let [key, value] of platformProps) {
    execProps.push(
      new build.bazel.remote.execution.v2.Platform.Property({
        name: key,
        value: value,
      })
    );
  }

  const request = new runner.RunRequest({
    gitRepo: new git.GitRepo({
      repoUrl: invocationModel.getRepo(),
    }),
    repoState: new git.RepoState({
      commitSha: invocationModel.getCommit(),
      branch: invocationModel.getBranchName(),
    }),
    steps: [
      ...(agent
        ? [
            new runner.Step({
              run: SETUP_AGENT_COMMANDS[agent],
            }),
          ]
        : []),
      new runner.Step({
        run: command,
      }),
    ],
    async: true,
    runRemotely: true,
    // In order to increase the odds of hitting a warm snapshot, set the two
    // most common default branch names as fallback keys (as a simplification
    // over fetching the actual default branch name).
    env: {
      GIT_REPO_DEFAULT_BRANCH: "master",
      GIT_BASE_BRANCH: "main",
    },
    execProperties: execProps,
    runnerFlags: runnerFlags,
    name: name,
  });

  return rpcService.service
    .run(request)
    .then((response: runner.RunResponse) => {
      let url = `/invocation/${response.invocationId}?queued=true`;
      if (autoOpenChild) {
        url += "&openChild=true";
      }
      window.open(url, "_blank");
    })
    .catch((error) => {
      error_service.handleError(error);
    });
}

// commandWithRemoteRunnerFlags adds useful flags to bazel commands run on a remote runner
export function commandWithRemoteRunnerFlags(command: string): string {
  // The buildbuddy_ configs point to the corresponding env that created the remote runner
  // action (Ex. If it was created in dev, points to the dev app).
  // These configs are defined in a .bazelrc the ci_runner creates in ci_runner/main.go
  const addlFlags =
    "--remote_cache_compression --config=buildbuddy_bes_backend --config=buildbuddy_bes_results_url --config=buildbuddy_remote_cache";
  command = appendBazelSubCommandArgs(command, addlFlags);
  return command;
}

// appendBazelSubcommandArgs appends bazel arguments to a bazel command
// *before* the arg separator ("--") if it exists, so that the arguments apply
// to the bazel subcommand ("build", "run", etc.) and not the binary being run
// (in the "bazel run" case).
function appendBazelSubCommandArgs(cmd: string, args: string): string {
  if (cmd == "") {
    return "";
  }
  const splitCmd = cmd.split(" -- ", 2);
  splitCmd[0] += " " + args + " ";
  return splitCmd.join(" -- ");
}
