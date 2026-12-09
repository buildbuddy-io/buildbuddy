import { Check, ChevronsDown, Download, ExternalLink, RefreshCw } from "lucide-react";
import React from "react";
import alertService from "../../../app/alert/alert_service";
import { User } from "../../../app/auth/user";
import Banner from "../../../app/components/banner/banner";
import Breadcrumbs from "../../../app/components/breadcrumbs/breadcrumbs";
import FilledButton, { OutlinedButton } from "../../../app/components/button/button";
import LinkButton from "../../../app/components/button/link_button";
import { FilterInput } from "../../../app/components/filter_input/filter_input";
import { TextLink } from "../../../app/components/link/link";
import Select, { Option } from "../../../app/components/select/select";
import Spinner from "../../../app/components/spinner/spinner";
import errorService from "../../../app/errors/error_service";
import router from "../../../app/router/router";
import rpcService, { CancelablePromise } from "../../../app/service/rpc_service";
import { normalizeRepoURL } from "../../../app/util/git";
import { linkReadOnlyGitHubAppURL, linkReadWriteGitHubAppURL } from "../../../app/util/github";
import { github } from "../../../proto/github_ts_proto";

type GitHubAppImportProps = {
  user: User;
};

type State = {
  installationsResponse: github.GetAppInstallationsResponse | null;
  installationsLoading: boolean;
  installationsFromGitHubResponse: github.GetGithubUserInstallationsResponse | null;
  installationsFromGitHubLoading: boolean;

  accessibleReposResponse: github.GetAccessibleReposResponse | null;
  accessibleReposLoading: boolean;
  repoListLimit: number;
  searchQuery: string;

  linkedReposLoading: boolean;
  linkedReposResponse: github.IGetLinkedReposResponse | null;

  selectedInstallation: github.AppInstallation | null;

  linkRequest: github.ILinkRepoRequest | null;
  linkLoading: boolean;

  importInstallationRequest: github.UserInstallation | null;
  importInstallationLoading: boolean;
};

const SEARCH_DEBOUNCE_DURATION_MS = 250;
const REPO_LIST_DEFAULT_LIMIT = 10;
const REPO_LIST_SHOW_MORE_INCREMENT = 10;

/**
 * Displays a page that lets the user link a GitHub repository to BuildBuddy.
 */
export default class GitHubAppImport extends React.Component<GitHubAppImportProps, State> {
  state: State = {
    installationsLoading: false,
    installationsResponse: null,
    installationsFromGitHubLoading: false,
    installationsFromGitHubResponse: null,

    accessibleReposResponse: null,
    accessibleReposLoading: false,

    linkedReposLoading: false,
    linkedReposResponse: null,
    repoListLimit: REPO_LIST_DEFAULT_LIMIT,
    searchQuery: "",

    selectedInstallation: null,

    linkLoading: false,
    linkRequest: null,

    importInstallationLoading: false,
    importInstallationRequest: null,
  };

  private fetchInstallationsRPC?: CancelablePromise;
  private fetchInstallationsFromGitHubRPC?: CancelablePromise;
  private linkedReposRPC?: CancelablePromise;
  private searchRPC?: CancelablePromise;

  componentDidMount() {
    document.title = "Link GitHub repo | BuildBuddy";
    this.fetch();
  }

  componentDidUpdate(prevProps: GitHubAppImportProps) {
    if (this.props.user !== prevProps.user) this.fetch();
  }

  /** Fetches installations from GitHub as well as BB-linked repos. */
  private fetch() {
    this.fetchInstallationsRPC?.cancel();
    this.fetchInstallationsFromGitHubRPC?.cancel();
    this.setState({
      installationsLoading: false,
      installationsResponse: null,
      installationsFromGitHubLoading: false,
      installationsFromGitHubResponse: null,
      linkedReposLoading: false,
      linkedReposResponse: null,
    });
    if (!this.props.user.githubLinked) return;

    this.setState({ installationsLoading: true });
    this.fetchInstallationsRPC = rpcService.service
      .getGitHubAppInstallations(new github.GetAppInstallationsRequest())
      .then((response) => {
        const selectedInstallation =
          response.installations.find(
            (installation) => installation.owner === this.state.selectedInstallation?.owner
          ) ||
          response.installations[0] ||
          null;
        this.setState(
          {
            installationsResponse: response,
            selectedInstallation,
          },
          () => {
            if (selectedInstallation) {
              this.search();
            } else {
              // If no app installations have been imported to BuildBuddy,
              // query GitHub (through a BB API) to fetch installations that the user has installed,
              // and prompt the user to import them to BuildBuddy.
              this.fetchInstallationsFromGitHub();
            }
          }
        );
      })
      .catch((e) => {
        errorService.handleError(e);
        this.fetchInstallationsFromGitHub();
      })
      .finally(() => this.setState({ installationsLoading: false }));

    this.setState({ linkedReposLoading: true });
    this.linkedReposRPC?.cancel();
    this.linkedReposRPC = rpcService.service
      .getLinkedGitHubRepos(github.GetLinkedReposRequest.create())
      .then((response) => this.setState({ linkedReposResponse: response }))
      .catch((e) => errorService.handleError(e))
      .finally(() => this.setState({ linkedReposLoading: false }));
  }

  private fetchInstallationsFromGitHub() {
    this.fetchInstallationsFromGitHubRPC?.cancel();
    this.setState({
      installationsFromGitHubLoading: true,
      installationsFromGitHubResponse: null,
    });
    this.fetchInstallationsFromGitHubRPC = rpcService.service
      .getGithubUserInstallations(new github.GetGithubUserInstallationsRequest())
      .then((response) => {
        this.setState({
          installationsFromGitHubResponse: response,
        });
      })
      .catch((e) => errorService.handleError(e))
      .finally(() => this.setState({ installationsFromGitHubLoading: false }));
  }

  private search() {
    this.searchRPC?.cancel();
    this.setState({ accessibleReposLoading: false, accessibleReposResponse: null });
    if (!this.props.user.githubLinked) return;

    this.setState({ accessibleReposLoading: true });

    this.searchRPC = rpcService.service
      .getAccessibleGitHubRepos(
        github.GetAccessibleReposRequest.create({
          installationId: this.state.selectedInstallation?.installationId,
          query: this.state.searchQuery,
        })
      )
      .then((response) => this.setState({ accessibleReposResponse: response }))
      .catch((e) => errorService.handleError(e))
      .finally(() => this.setState({ accessibleReposLoading: false }));
  }

  private searchTimeout?: number;
  private onChangeSearch(e: React.ChangeEvent<HTMLInputElement>) {
    const searchQuery = e.target.value;
    this.setState({ searchQuery, accessibleReposLoading: true });
    window.clearTimeout(this.searchTimeout);
    this.searchTimeout = window.setTimeout(() => this.search(), SEARCH_DEBOUNCE_DURATION_MS);
  }

  private onChangeOwner(e: React.ChangeEvent<HTMLSelectElement>) {
    const owner = e.target.value;
    const selectedInstallation =
      this.state.installationsResponse?.installations?.find((installation) => installation.owner === owner) || null;
    this.setState({ selectedInstallation, searchQuery: "" }, () => this.search());
  }

  private onClickShowMore() {
    this.setState({ repoListLimit: this.state.repoListLimit + REPO_LIST_SHOW_MORE_INCREMENT });
  }

  private onClickLinkRepo(repoUrl: string) {
    const linkRequest = github.LinkRepoRequest.create({ repoUrl });
    this.setState({ linkRequest, linkLoading: true });
    rpcService.service
      .linkGitHubRepo(linkRequest)
      .then(() => {
        alertService.success("Successfully linked " + repoUrl);
        router.navigateTo("/workflows/");
      })
      .catch((e) => errorService.handleError(e))
      .finally(() => this.setState({ linkRequest: null, linkLoading: false }));
  }
  private getLinkedRepoUrls(): Set<string> {
    return new Set(this.state.linkedReposResponse?.repos?.map((repo) => repo.repoUrl) || []);
  }

  private onClickInstallApp() {
    rpcService.service
      .getGitHubAppInstallPath(new github.GetGithubAppInstallPathRequest())
      .then((response) => {
        const path = `${response.installPath}?${new URLSearchParams({
          user_id: this.props.user?.displayUser?.userId?.id || "",
          group_id: this.props.user?.selectedGroup?.id || "",
          redirect_url: window.location.href,
          install: "true",
        })}`;
        window.location.href = path;
      })
      .catch((e) => errorService.handleError(e));
  }

  private onClickImportInstallation(installation: github.UserInstallation) {
    this.setState({ importInstallationRequest: installation, importInstallationLoading: true });
    rpcService.service
      .linkGitHubAppInstallation(
        github.LinkAppInstallationRequest.create({
          installationId: installation.id,
          appId: installation.appId,
        })
      )
      .then(() => {
        alertService.success(`Successfully imported github.com/${installation.login}`);
        this.fetch();
      })
      .catch((e) => errorService.handleError(e))
      .finally(() => this.setState({ importInstallationRequest: null, importInstallationLoading: false }));
  }

  private renderImportInstallation() {
    if (this.state.installationsFromGitHubLoading) {
      return (
        <Banner type="info" className="install-app-banner">
          <div>Checking GitHub for BuildBuddy app installations...</div>
          <Spinner />
        </Banner>
      );
    }

    const installationsFromGitHub = this.state.installationsFromGitHubResponse?.installations || [];
    if (!installationsFromGitHub.length) {
      return (
        <Banner type="info" className="install-app-banner">
          <div>To link a repository, install the BuildBuddy app on GitHub.</div>
          <div className="installation-import-actions">
            <LinkButton className="big-button" onClick={this.onClickInstallApp.bind(this)}>
              Install
            </LinkButton>
            <OutlinedButton className="big-button" onClick={this.fetchInstallationsFromGitHub.bind(this)}>
              <RefreshCw className="icon" />
              Check GitHub
            </OutlinedButton>
          </div>
        </Banner>
      );
    }

    return (
      <Banner type="info" className="install-app-banner">
        <div>Import an existing BuildBuddy app installation or set up a new one.</div>
        {!this.props.user.canCall("linkGitHubAppInstallation") && (
          <div>You need admin access to import a GitHub app installation.</div>
        )}
        <div className="github-installation-import-list">
          {installationsFromGitHub.map((installation) => {
            const isImporting = this.state.importInstallationRequest?.id.toString() === installation.id.toString();
            return (
              <div className="github-installation-import-item" key={installation.id.toString()}>
                <div className="github-installation-import-owner">{installation.login}</div>
                {isImporting ? (
                  <Spinner />
                ) : (
                  <FilledButton
                    disabled={
                      this.state.importInstallationLoading || !this.props.user.canCall("linkGitHubAppInstallation")
                    }
                    onClick={this.onClickImportInstallation.bind(this, installation)}>
                    <Download className="icon" />
                    Import
                  </FilledButton>
                )}
              </div>
            );
          })}
        </div>
        <OutlinedButton className="big-button" onClick={this.onClickInstallApp.bind(this)}>
          Configure new installation on GitHub
          <ExternalLink className="install-app-icon" size={16} aria-hidden="true" />
        </OutlinedButton>
      </Banner>
    );
  }

  private renderRepos() {
    if (!this.state.accessibleReposResponse) return null;

    if (!this.state.accessibleReposResponse.repoUrls?.length) {
      return <Banner type="info">No repos were found.</Banner>;
    }

    const alreadyLinkedUrls = this.getLinkedRepoUrls();
    return (
      <>
        <div className="repo-list">
          {this.state.accessibleReposResponse?.repoUrls?.slice(0, this.state.repoListLimit).map((repoUrl) => {
            const [owner, repoName] = parseOwnerRepo(repoUrl);
            return (
              <div className="repo-item">
                <div className="owner-repo" title={repoUrl}>
                  <span>{owner}</span>
                  <span className="repo-owner-separator">/</span>
                  <span className="repo-name">{repoName}</span>
                </div>
                {alreadyLinkedUrls.has(repoUrl) ? (
                  <div className="created-indicator" title="Already added">
                    <Check className="green" />
                  </div>
                ) : this.state.linkRequest?.repoUrl === repoUrl ? (
                  <Spinner />
                ) : (
                  <FilledButton disabled={this.state.linkLoading} onClick={this.onClickLinkRepo.bind(this, repoUrl)}>
                    Link
                  </FilledButton>
                )}
              </div>
            );
          })}
        </div>
        {this.state.repoListLimit < (this.state.accessibleReposResponse?.repoUrls?.length || 0) && (
          <div className="show-more-button-container">
            <OutlinedButton className="show-more-button" onClick={this.onClickShowMore.bind(this)}>
              <span>Show more repos</span>
              <ChevronsDown className="show-more-icon" />
            </OutlinedButton>
          </div>
        )}
        <div className="create-other-container">
          <a className="create-other clickable" onClick={this.onClickInstallApp.bind(this)}>
            Don't see a repo in this list? Configure repo permissions <ExternalLink />
          </a>
        </div>
      </>
    );
  }

  render() {
    if (this.state.installationsLoading) {
      return <div className="loading"></div>;
    }
    return (
      <div className="workflows-github-import">
        <div className="shelf">
          <div className="container">
            <Breadcrumbs>
              <span>
                <TextLink href="/workflows/">Workflows</TextLink>
              </span>
              <span>Link GitHub repo</span>
            </Breadcrumbs>
            <div className="title">Link GitHub repo</div>
          </div>
        </div>
        <div className="container content-container">
          {!this.props.user.githubLinked && (
            <Banner type="info" className="install-app-banner">
              <div>
                To get started, link a GitHub account to your BuildBuddy account through one of the BuildBuddy GitHub
                apps.
              </div>
              <div>
                To see requested permissions for each app, click through the install flow. There will be a final
                confirmation screen before any permissions are granted.
              </div>
              <LinkButton
                className="big-button"
                href={linkReadWriteGitHubAppURL(
                  this.props.user?.displayUser?.userId?.id || "",
                  this.props.user?.selectedGroup?.id || ""
                )}>
                Link via the read-write app
              </LinkButton>
              <LinkButton
                className="big-button"
                href={linkReadOnlyGitHubAppURL(
                  this.props.user?.displayUser?.userId?.id || "",
                  this.props.user?.selectedGroup?.id || ""
                )}>
                Link via the read-only app
              </LinkButton>
            </Banner>
          )}
          {this.props.user.githubLinked &&
            !this.state.installationsResponse?.installations?.length &&
            this.renderImportInstallation()}
          {Boolean(this.state.installationsResponse?.installations?.length) && (
            <>
              <div className="repo-search">
                <Select
                  value={this.state.selectedInstallation?.owner || ""}
                  onChange={this.onChangeOwner.bind(this)}
                  className="owner-picker">
                  {this.state.installationsResponse?.installations?.map((installation) => (
                    <Option key={installation.owner} value={installation.owner}>
                      {installation.owner}
                    </Option>
                  ))}
                </Select>
                <FilterInput value={this.state.searchQuery} onChange={this.onChangeSearch.bind(this)} />
              </div>
              {this.state.accessibleReposLoading || this.state.linkedReposLoading ? (
                <div className="loading loading-slim repos-loading" />
              ) : (
                this.renderRepos()
              )}
            </>
          )}
        </div>
      </div>
    );
  }
}

function parseOwnerRepo(url: string): [string, string] {
  url = normalizeRepoURL(url);
  return new URL(url).pathname.split("/").slice(1, 3) as [string, string];
}
