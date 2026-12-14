import { Check, Copy, Eye, EyeOff } from "lucide-react";
import moment from "moment";
import React from "react";
import alert_service from "../../../app/alert/alert_service";
import { User } from "../../../app/auth/auth_service";
import CertificateDownloadLink from "../../../app/auth/certificate_download_link";
import capabilities from "../../../app/capabilities/capabilities";
import Banner from "../../../app/components/banner/banner";
import FilledButton, { OutlinedButton } from "../../../app/components/button/button";
import Dialog, {
  DialogBody,
  DialogFooter,
  DialogFooterButtons,
  DialogHeader,
  DialogTitle,
} from "../../../app/components/dialog/dialog";
import TextInput from "../../../app/components/input/input";
import Modal from "../../../app/components/modal/modal";
import Select, { Option } from "../../../app/components/select/select";
import Spinner from "../../../app/components/spinner/spinner";
import errorService from "../../../app/errors/error_service";
import format from "../../../app/format/format";
import rpcService, { CancelablePromise, UnaryRpcMethod } from "../../../app/service/rpc_service";
import { copyToClipboard } from "../../../app/util/clipboard";
import { BuildBuddyError } from "../../../app/util/errors";
import { secondsToDuration, timestampToDate } from "../../../app/util/proto";
import { api_key } from "../../../proto/api_key_ts_proto";
import { capability } from "../../../proto/capability_ts_proto";
import { google as google_duration } from "../../../proto/duration_ts_proto";
import { withKey } from "../../../app/util/react";

export interface ApiKeysComponentProps {
  /** The authenticated user. */
  user: User;

  /** Whether to show only user-owned keys. */
  userOwnedOnly?: boolean;

  get: UnaryRpcMethod<api_key.GetApiKeysRequest, api_key.GetApiKeysResponse>;
  create: UnaryRpcMethod<api_key.CreateApiKeyRequest, api_key.CreateApiKeyResponse>;
  update: UnaryRpcMethod<api_key.UpdateApiKeyRequest, api_key.UpdateApiKeyResponse>;
  delete: UnaryRpcMethod<api_key.DeleteApiKeyRequest, api_key.DeleteApiKeyResponse>;
}

interface State {
  initialLoadError: string | null;
  getApiKeysResponse: api_key.GetApiKeysResponse | null;

  createForm: FormState<api_key.CreateApiKeyRequest>;

  updateForm: FormState<api_key.UpdateApiKeyRequest>;

  createdApiKey: api_key.ApiKey | null;
  createdApiKeyCertificate: api_key.Certificate | null;
  isCertGenerationEnabled: boolean | null;

  keyToDelete: api_key.ApiKey | null;
  isDeleteModalOpen: boolean;
  isDeleteModalSubmitting: boolean;
}

// Units for the "expires in" dropdown.
const EXPIRES_IN_UNIT_SECONDS = {
  minutes: 60,
  hours: 60 * 60,
  days: 24 * 60 * 60,
};

const MAX_EXPIRES_IN_SECONDS = 25 * 365 * 24 * 60 * 60; // 25 years

type ExpiresIn = {
  // Raw input text, converted to a duration on submit. Empty means "never".
  input: string;
  unit: keyof typeof EXPIRES_IN_UNIT_SECONDS;
};

// Must be defined before INITIAL_STATE, which uses it via newFormState().
const DEFAULT_EXPIRES_IN: ExpiresIn = { input: "", unit: "days" };

const INITIAL_STATE: State = {
  initialLoadError: null,
  getApiKeysResponse: null,

  createForm: newFormState(api_key.CreateApiKeyRequest.create()),

  updateForm: newFormState(api_key.UpdateApiKeyRequest.create()),

  createdApiKey: null,
  createdApiKeyCertificate: null,
  isCertGenerationEnabled: null,

  keyToDelete: null,
  isDeleteModalOpen: false,
  isDeleteModalSubmitting: false,
};

type ApiKeyFields = api_key.ICreateApiKeyRequest | api_key.IUpdateApiKeyRequest;

const DEFAULT_VISIBILITY = [api_key.Visibility.VISIBLE_TO_GROUP_ADMINS];

type FormState<T extends ApiKeyFields> = {
  isOpen: boolean;
  isSubmitting: boolean;
  request: T;
  expiresIn: ExpiresIn;
};

export default class ApiKeysComponent extends React.Component<ApiKeysComponentProps, State> {
  state: State = INITIAL_STATE;

  private createFormRef = React.createRef<HTMLFormElement>();
  private updateFormRef = React.createRef<HTMLFormElement>();
  private deleteButtonRef = React.createRef<HTMLButtonElement>();

  componentDidMount() {
    this.fetchApiKeys();
  }

  componentDidUpdate(prevProps: ApiKeysComponentProps) {
    if (prevProps.user !== this.props.user) {
      this.setState(INITIAL_STATE);
      const _ = this.fetchApiKeys();
    }
  }

  private async fetchApiKeys() {
    if (!this.props.user) return;

    try {
      const response = await this.props.get(
        api_key.GetApiKeysRequest.create({
          groupId: this.props.user.selectedGroup.id,
          includeExpired: true,
        })
      );
      this.setState({ getApiKeysResponse: response });
    } catch (e) {
      this.setState({ initialLoadError: BuildBuddyError.parse(e).description });
    } finally {
      this.setState({
        createForm: newFormState(api_key.CreateApiKeyRequest.create()),
        updateForm: newFormState(api_key.UpdateApiKeyRequest.create()),
      });
    }
  }

  private defaultCapabilities(): capability.Capability[] {
    // For org-level keys, default to CACHE_WRITE.
    if (!this.props.userOwnedOnly) {
      return [capability.Capability.CACHE_WRITE];
    }

    // If the new roles are not yet enabled, default to just CAS_WRITE.
    if (!capabilities.config.readerWriterRolesEnabled) {
      return [capability.Capability.CAS_WRITE];
    }

    // For user-owned keys, default to the highest allowed capability.
    const allowList = this.props.user.selectedGroup.allowedUserApiKeyCapabilities ?? [];
    if (allowList.includes(capability.Capability.CACHE_WRITE)) {
      return [capability.Capability.CACHE_WRITE];
    }
    if (allowList.includes(capability.Capability.CAS_WRITE)) {
      return [capability.Capability.CAS_WRITE];
    }
    return [];
  }

  // Creation modal

  private async onClickCreateNew() {
    this.setState({
      createForm: {
        isOpen: true,
        isSubmitting: false,
        request: new api_key.CreateApiKeyRequest({
          capability: this.defaultCapabilities(),
          visibility: DEFAULT_VISIBILITY,
        }),
        expiresIn: DEFAULT_EXPIRES_IN,
      },
    });
    setTimeout(() => {
      this.createFormRef.current?.querySelector("input")?.focus();
    });
  }
  private async onCloseCreateForm() {
    this.setState({ createForm: newFormState(api_key.CreateApiKeyRequest.create()) });
  }
  private onChangeCreateFormExpiresIn(e: React.ChangeEvent<HTMLInputElement | HTMLSelectElement>) {
    const { name, value } = e.target;
    this.setState((state) => ({
      createForm: { ...state.createForm, expiresIn: { ...state.createForm.expiresIn, [name]: value } },
    }));
  }
  private onChangeCreateForm(name: string, value: any) {
    this.setState((state) => ({
      createForm: {
        ...state.createForm,
        request: new api_key.CreateApiKeyRequest({ ...state.createForm.request, [name]: value }),
      },
    }));
  }
  private async onSubmitCreateNewForm(e: React.FormEvent) {
    e.preventDefault();
    if (!this.props.user) return;

    try {
      this.setState({ createForm: { ...this.state.createForm, isSubmitting: true } });
      const response = await this.props.create(
        new api_key.CreateApiKeyRequest({
          ...this.state.createForm.request,
          expiresIn: expiresInToDuration(this.state.createForm.expiresIn),
        })
      );
      if (response.apiKey) {
        const shouldFetchCreatedApiKeyCertificate = !this.isCertGenerationExplicitlyDisabled();
        this.setState({ createdApiKey: response.apiKey, createdApiKeyCertificate: null });
        if (shouldFetchCreatedApiKeyCertificate) {
          this.fetchCreatedApiKeyCertificate(response.apiKey.id);
        }
      }
    } catch (e) {
      this.setState({ createForm: { ...this.state.createForm, isSubmitting: false } });
      errorService.handleError(e);
      return;
    }

    await this.fetchApiKeys();
  }

  // Update modal

  private async onClickUpdate(apiKey: api_key.ApiKey) {
    this.setState({
      updateForm: {
        isOpen: true,
        isSubmitting: false,
        request: new api_key.UpdateApiKeyRequest({
          id: apiKey.id,
          label: apiKey.label,
          capability: [...apiKey.capability],
          visibleToDevelopers: apiKey.visibleToDevelopers,
          visibility: [...apiKey.visibility],
        }),
        expiresIn: DEFAULT_EXPIRES_IN,
      },
    });
    setTimeout(() => {
      this.updateFormRef.current?.querySelector("input")?.focus();
    });
  }
  private async onCloseUpdateForm() {
    this.setState({ updateForm: newFormState(api_key.UpdateApiKeyRequest.create()) });
  }
  private onChangeUpdateForm(name: string, value: any) {
    this.setState((state) => ({
      updateForm: {
        ...state.updateForm,
        request: new api_key.UpdateApiKeyRequest({ ...state.updateForm.request, [name]: value }),
      },
    }));
  }
  private async onSubmitUpdateForm(e: React.FormEvent) {
    e.preventDefault();
    if (!this.props.user) return;

    try {
      this.setState({ updateForm: { ...this.state.updateForm, isSubmitting: true } });
      await this.props.update(
        api_key.UpdateApiKeyRequest.create({
          ...this.state.updateForm.request,
        })
      );
    } catch (e) {
      this.setState({ updateForm: { ...this.state.updateForm, isSubmitting: false } });
      errorService.handleError(e);
      return;
    }

    await this.fetchApiKeys();
  }

  // Delete modal

  private onClickDelete(keyToDelete: api_key.ApiKey) {
    this.setState({ keyToDelete, isDeleteModalOpen: true });
    setTimeout(() => {
      this.deleteButtonRef.current?.focus();
    });
  }
  private onCloseDeleteModal() {
    if (!this.state.isDeleteModalSubmitting) {
      this.setState({ isDeleteModalOpen: false });
    }
  }
  private async onConfirmDelete() {
    try {
      this.setState({ isDeleteModalSubmitting: true });
      await this.props.delete(new api_key.DeleteApiKeyRequest({ id: this.state.keyToDelete!.id }));
      await this.fetchApiKeys();
      this.setState({ isDeleteModalOpen: false });
    } catch (e) {
      errorService.handleError(e);
    } finally {
      this.setState({ isDeleteModalSubmitting: false });
    }
  }

  private onChangeLabel(onChange: (name: string, value: any) => any, e: React.ChangeEvent<HTMLInputElement>) {
    onChange(e.target.name, e.target.value);
  }

  private onDismissCreatedApiKey() {
    this.setState({ createdApiKey: null, createdApiKeyCertificate: null });
  }

  private async fetchCreatedApiKeyCertificate(apiKeyId: string) {
    try {
      const response = await rpcService.service.getApiKey(
        api_key.GetApiKeyRequest.create({
          apiKeyId,
          includeCertificate: true,
        })
      );
      if (this.state.createdApiKey?.id !== apiKeyId) return;
      const certificate = response.apiKey?.certificate ? api_key.Certificate.create(response.apiKey.certificate) : null;
      this.setState({
        createdApiKeyCertificate: certificate,
        isCertGenerationEnabled: Boolean(certificate?.cert && certificate?.key),
      });
    } catch (e) {
      const error = BuildBuddyError.parse(e);
      if (error.code === "FailedPrecondition" || error.code === "Unimplemented") {
        this.setState({ isCertGenerationEnabled: false });
        return;
      }
    }
  }

  private onSelectReadOnly(onChange: (name: string, value: any) => any) {
    onChange("capability", []);
  }

  private onSelectCASOnly(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.CAS_WRITE]);
  }

  private onSelectRBEOnly(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.CAS_WRITE, capability.Capability.RBE_CACHE_WRITE]);
  }

  private onSelectReadWrite(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.CACHE_WRITE]);
  }

  private onSelectExecutor(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.CACHE_WRITE, capability.Capability.REGISTER_EXECUTOR]);
  }

  private onSelectCacheProxy(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.CACHE_WRITE, capability.Capability.REGISTER_CACHE_PROXY]);
  }

  private onSelectOrgAdmin(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.ORG_ADMIN]);
  }

  private onSelectAuditLogReader(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.AUDIT_LOG_READ]);
  }

  private onSelectSendNotification(onChange: (name: string, value: any) => any) {
    onChange("capability", [capability.Capability.SEND_NOTIFICATION]);
  }

  private onChangeVisibility(
    onChange: (name: string, value: any) => any,
    request: ApiKeyFields,
    e: React.ChangeEvent<HTMLInputElement>
  ) {
    // Only toggle the non-admin visibility bit so that other bits survive an edit.
    const visibility: api_key.Visibility[] = (request.visibility ?? []).filter(
      (v) => v !== api_key.Visibility.VISIBLE_TO_DEVELOPERS
    );
    if (e.target.checked) visibility.push(api_key.Visibility.VISIBLE_TO_DEVELOPERS);
    onChange("visibleToDevelopers", e.target.checked);
    onChange("visibility", visibility);
  }

  private canSetCapabilities(caps: capability.Capability[]): boolean {
    // Org-level keys do not have capability restrictions.
    if (!this.props.userOwnedOnly) return true;

    // If the new roles are not yet enabled, only let admins change capabilities.
    if (!capabilities.config.readerWriterRolesEnabled) {
      return this.props.user.isGroupAdmin();
    }

    // For user-owned keys, use the allowlist to restrict capabilities.
    const allowList = this.props.user.selectedGroup.allowedUserApiKeyCapabilities ?? [];
    return caps.every((capability) => allowList.includes(capability));
  }

  private canEdit(): boolean {
    return this.props.userOwnedOnly || this.props.user.canCall("updateApiKey");
  }

  private isAPIKeyValueReadbackExplicitlyDisabled(): boolean {
    return capabilities.config.apiKeyValueReadbackEnabled === false;
  }

  private isCertGenerationExplicitlyDisabled(): boolean {
    return this.state.isCertGenerationEnabled === false;
  }

  private renderModal<T extends ApiKeyFields>({
    title,
    submitLabel,
    onRequestClose,
    onSubmit,
    onChange,
    ref,
    formState: { request, isOpen, isSubmitting, expiresIn },
    showExpiration,
  }: {
    title: string;
    submitLabel: string;
    onRequestClose: () => any;
    onSubmit: (e: React.FormEvent) => any;
    onChange: (name: string, value: any) => any;
    ref: React.RefObject<HTMLFormElement>;
    formState: FormState<T>;
    // Disallow expiration time updates for existing keys.
    showExpiration?: boolean;
  }) {
    return (
      <Modal isOpen={isOpen} onRequestClose={onRequestClose} shouldFocusAfterRender={false}>
        <Dialog>
          <DialogHeader>
            <DialogTitle>{title}</DialogTitle>
          </DialogHeader>
          <form ref={ref} className="api-keys-form" onSubmit={onSubmit}>
            <DialogBody>
              <div className="field-container">
                <label className="note-input-label" htmlFor="label">
                  Label <span className="field-description">(what's this key for?)</span>
                </label>
                <TextInput
                  name="label"
                  onChange={this.onChangeLabel.bind(this, onChange)}
                  value={request?.label || ""}
                />
              </div>
              <fieldset className="form-section">
                <legend>Key type</legend>
                <div className="field-container">
                  <label className="checkbox-row">
                    <input
                      type="radio"
                      onChange={this.onSelectReadOnly.bind(this, onChange)}
                      checked={isReadOnly(request)}
                      disabled={!this.canSetCapabilities([])}
                    />
                    <span>
                      Read-only key <span className="field-description">(disable all remote cache uploads)</span>
                    </span>
                  </label>
                </div>
                <div className="field-container">
                  <label className="checkbox-row">
                    <input
                      type="radio"
                      onChange={this.onSelectCASOnly.bind(this, onChange)}
                      checked={isCASOnly(request)}
                      disabled={!this.canSetCapabilities([capability.Capability.CAS_WRITE])}
                      debug-id="cas-only-radio-button"
                    />
                    <span>
                      CAS-only key <span className="field-description">(disable action cache uploads)</span>
                    </span>
                  </label>
                </div>
                {!this.props.userOwnedOnly && (
                  <div className="field-container">
                    <label className="checkbox-row">
                      <input
                        type="radio"
                        onChange={this.onSelectRBEOnly.bind(this, onChange)}
                        checked={isRBEOnly(request)}
                        debug-id="rbe-only-radio-button"
                      />
                      <span>
                        RBE-only key{" "}
                        <span className="field-description">
                          (allow action cache uploads from remote execution only)
                        </span>
                      </span>
                    </label>
                  </div>
                )}
                <div className="field-container">
                  <label className="checkbox-row">
                    <input
                      type="radio"
                      onChange={this.onSelectReadWrite.bind(this, onChange)}
                      checked={isReadWrite(request)}
                      disabled={!this.canSetCapabilities([capability.Capability.CACHE_WRITE])}
                    />
                    <span>
                      Read+Write key <span className="field-description">(allow all remote cache uploads)</span>
                    </span>
                  </label>
                </div>

                {/* User-owned keys cannot be used to register executors. */}
                {capabilities.executorKeyCreation && !this.props.userOwnedOnly && (
                  <div className="field-container">
                    <label className="checkbox-row">
                      <input
                        type="radio"
                        onChange={this.onSelectExecutor.bind(this, onChange)}
                        checked={isExecutorKey(request)}
                      />
                      <span>
                        Executor key <span className="field-description">(for self-hosted executors)</span>
                      </span>
                    </label>
                  </div>
                )}
                {/* User-owned keys cannot be used to register cache proxies. */}
                {capabilities.cacheProxyKeyCreation && !this.props.userOwnedOnly && (
                  <div className="field-container">
                    <label className="checkbox-row">
                      <input
                        type="radio"
                        onChange={this.onSelectCacheProxy.bind(this, onChange)}
                        checked={isCacheProxyKey(request)}
                      />
                      <span>
                        Cache proxy key <span className="field-description">(for self-hosted cache proxies)</span>
                      </span>
                    </label>
                  </div>
                )}
                {/* User-owned keys cannot be used for SCIM. */}
                {capabilities.config.orgAdminApiKeyCreationEnabled && !this.props.userOwnedOnly && (
                  <div className="field-container">
                    <label className="checkbox-row">
                      <input
                        type="radio"
                        onChange={this.onSelectOrgAdmin.bind(this, onChange)}
                        checked={isOrgAdminKey(request)}
                      />
                      <span>
                        Org admin key <span className="field-description">(for external user management)</span>
                      </span>
                    </label>
                  </div>
                )}
                {capabilities.config.auditLogsUiEnabled && !this.props.userOwnedOnly && (
                  <div className="field-container">
                    <label className="checkbox-row">
                      <input
                        type="radio"
                        onChange={this.onSelectAuditLogReader.bind(this, onChange)}
                        checked={isAuditLogReader(request)}
                      />
                      <span>
                        Audit log reader key <span className="field-description">(for reading audit logs)</span>
                      </span>
                    </label>
                  </div>
                )}
                {/* User-owned keys cannot be used to send notifications. */}
                {!this.props.userOwnedOnly && (
                  <div className="field-container">
                    <label className="checkbox-row">
                      <input
                        type="radio"
                        onChange={this.onSelectSendNotification.bind(this, onChange)}
                        checked={isSendNotificationKey(request)}
                      />
                      <span>
                        Notification key{" "}
                        <span className="field-description">(for sending notifications via the API)</span>
                      </span>
                    </label>
                  </div>
                )}
              </fieldset>
              {/* Non-admin visibility does not apply to user-level keys. */}
              {!this.props.userOwnedOnly && (
                <fieldset className="form-section">
                  <legend>Visibility</legend>
                  <div className="field-container">
                    <label className="checkbox-row">
                      <input
                        type="checkbox"
                        onChange={this.onChangeVisibility.bind(this, onChange, request)}
                        checked={request.visibleToDevelopers}
                      />
                      <span>
                        Visible to non-admins <span className="field-description">(org members with write access)</span>
                      </span>
                    </label>
                  </div>
                </fieldset>
              )}
              {showExpiration && (
                <fieldset className="form-section">
                  <legend>Expiration</legend>
                  <div className="field-container expires-in-row">
                    <TextInput
                      type="number"
                      name="input"
                      aria-label="Expires in"
                      className="expires-in-input"
                      placeholder="Never"
                      min={1}
                      max={Math.floor(MAX_EXPIRES_IN_SECONDS / EXPIRES_IN_UNIT_SECONDS[expiresIn.unit])}
                      step={1}
                      onChange={this.onChangeCreateFormExpiresIn.bind(this)}
                      value={expiresIn.input}
                    />
                    <Select
                      name="unit"
                      aria-label="Expiration unit"
                      onChange={this.onChangeCreateFormExpiresIn.bind(this)}
                      value={expiresIn.unit}>
                      {Object.keys(EXPIRES_IN_UNIT_SECONDS).map((unit) => (
                        <Option key={unit} value={unit}>
                          {unit}
                        </Option>
                      ))}
                    </Select>
                    <span className="field-description">Leave blank for permanent keys.</span>
                  </div>
                </fieldset>
              )}
            </DialogBody>
            <DialogFooter>
              <DialogFooterButtons>
                {isSubmitting && <Spinner />}
                <OutlinedButton type="button" onClick={onRequestClose}>
                  Cancel
                </OutlinedButton>
                <FilledButton type="submit" disabled={isSubmitting}>
                  {submitLabel}
                </FilledButton>
              </DialogFooterButtons>
            </DialogFooter>
          </form>
        </Dialog>
      </Modal>
    );
  }

  render() {
    if (!this.props.user) return <></>;

    const {
      keyToDelete,
      createForm,
      updateForm,
      createdApiKey,
      createdApiKeyCertificate,
      getApiKeysResponse,
      isDeleteModalOpen,
      initialLoadError,
    } = this.state;
    const apiKeyValueReadbackEnabled = !this.isAPIKeyValueReadbackExplicitlyDisabled();
    const canUpdate = this.props.user.canCall(this.props.userOwnedOnly ? "updateUserApiKey" : "updateApiKey");

    if (!getApiKeysResponse) {
      return (
        <div className="api-keys">
          {this.state.initialLoadError ? (
            <div className="error-container">{initialLoadError}</div>
          ) : (
            <div className="loading" />
          )}
        </div>
      );
    }

    return (
      <div className="api-keys">
        {this.canEdit() && (
          <div>
            <FilledButton
              className="big-button"
              onClick={this.onClickCreateNew.bind(this)}
              debug-id="create-new-api-key">
              Create new API key
            </FilledButton>
          </div>
        )}
        {createdApiKey?.value && (
          <Banner type="success" className="api-key-created-banner" onDismiss={this.onDismissCreatedApiKey.bind(this)}>
            <div className="api-key-created-banner-content">
              <div>
                Created API key <b title={createdApiKey.label || undefined}>{createdApiKey.label || "Untitled key"}</b>
                {apiKeyValueReadbackEnabled ? "." : " (save this value - it will not be accessible later)."}
              </div>
              <div className="api-key-created-value-row">
                <ApiKeyField apiKey={createdApiKey} />
                {createdApiKeyCertificate?.cert && (
                  <>
                    <CertificateDownloadLink filename="buildbuddy-cert.pem" contents={createdApiKeyCertificate.cert}>
                      Download cert (.pem)
                    </CertificateDownloadLink>
                    {createdApiKeyCertificate?.key && (
                      <CertificateDownloadLink filename="buildbuddy-key.pem" contents={createdApiKeyCertificate.key}>
                        Download cert (.key)
                      </CertificateDownloadLink>
                    )}
                  </>
                )}
              </div>
            </div>
          </Banner>
        )}

        {this.renderModal({
          title: "New API key",
          submitLabel: "Create",
          formState: createForm,
          ref: this.createFormRef,
          onChange: this.onChangeCreateForm.bind(this),
          onSubmit: this.onSubmitCreateNewForm.bind(this),
          onRequestClose: this.onCloseCreateForm.bind(this),
          showExpiration: true,
        })}
        {this.renderModal({
          title: "Edit API key",
          submitLabel: "Save",
          formState: updateForm,
          ref: this.updateFormRef,
          onChange: this.onChangeUpdateForm.bind(this),
          onSubmit: this.onSubmitUpdateForm.bind(this),
          onRequestClose: this.onCloseUpdateForm.bind(this),
        })}

        <div className="api-keys-list">
          {!this.props.userOwnedOnly && getApiKeysResponse.apiKey.length == 0 && !this.canEdit() && (
            <div className="no-api-keys-message">
              No API keys are available to your role. Only organization admins can create API keys.
            </div>
          )}
          {getApiKeysResponse.apiKey.map((key) => (
            <div key={key.id} className="api-key-list-item">
              <div className="api-key-label">
                {key.label ? (
                  <span title={key.label}>{key.label}</span>
                ) : (
                  <span className="untitled-key">Untitled key</span>
                )}
              </div>
              {renderDetails(key, apiKeyValueReadbackEnabled)}
              <div
                className="api-key-capabilities"
                title={
                  key.visibleToDevelopers
                    ? "Visible to non-admin members of this organization with write access"
                    : undefined
                }>
                <span>{describeCapabilities(key)}</span>
              </div>
              {isExpired(key) && apiKeyValueReadbackEnabled ? (
                <div className="api-key-value api-key-value-expired">
                  <span className="display-value">EXPIRED</span>
                </div>
              ) : (
                apiKeyValueReadbackEnabled && <ApiKeyField apiKey={key} />
              )}
              {canUpdate && !isExpired(key) && (
                <OutlinedButton className="api-key-edit-button" onClick={this.onClickUpdate.bind(this, key)}>
                  Edit
                </OutlinedButton>
              )}
              {this.props.user.canCall(this.props.userOwnedOnly ? "deleteUserApiKey" : "deleteApiKey") && (
                <OutlinedButton
                  onClick={this.onClickDelete.bind(this, key)}
                  className={`destructive ${canUpdate && isExpired(key) ? "api-key-delete-button-wide" : ""}`}>
                  Delete
                </OutlinedButton>
              )}
            </div>
          ))}
        </div>

        <Modal
          className="api-keys-delete-modal"
          isOpen={Boolean(isDeleteModalOpen)}
          onRequestClose={this.onCloseDeleteModal.bind(this)}
          shouldFocusAfterRender={false}>
          <Dialog>
            <DialogHeader>
              <DialogTitle>Confirm deletion</DialogTitle>
            </DialogHeader>
            <DialogBody>
              Are you sure you want to delete the API key{" "}
              <span className="delete-modal-key-label">{keyToDelete?.label ? keyToDelete.label : "Untitled key"}</span>?
              This action cannot be undone.
            </DialogBody>
            <DialogFooter>
              <DialogFooterButtons>
                {this.state.isDeleteModalSubmitting && <Spinner />}
                <OutlinedButton
                  disabled={this.state.isDeleteModalSubmitting}
                  onClick={this.onCloseDeleteModal.bind(this)}>
                  Cancel
                </OutlinedButton>
                <FilledButton
                  ref={this.deleteButtonRef}
                  className="destructive"
                  disabled={this.state.isDeleteModalSubmitting}
                  onClick={this.onConfirmDelete.bind(this)}>
                  Delete
                </FilledButton>
              </DialogFooterButtons>
            </DialogFooter>
          </Dialog>
        </Modal>
      </div>
    );
  }
}

function capabilitiesToInt(capabilities: capability.Capability[]): number {
  let out = 0;
  for (const capability of capabilities) {
    out |= capability;
  }
  return out;
}

function hasExactCapabilities<T extends ApiKeyFields>(apiKey: T | null, capabilities: capability.Capability[]) {
  return capabilitiesToInt(apiKey?.capability || []) === capabilitiesToInt(capabilities);
}

function isReadWrite<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.CACHE_WRITE]);
}

function isCASOnly<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.CAS_WRITE]);
}

function isRBEOnly<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.CAS_WRITE, capability.Capability.RBE_CACHE_WRITE]);
}

function isExecutorKey<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.CACHE_WRITE, capability.Capability.REGISTER_EXECUTOR]);
}

function isCacheProxyKey<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.CACHE_WRITE, capability.Capability.REGISTER_CACHE_PROXY]);
}

function isOrgAdminKey<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.ORG_ADMIN]);
}

function isAuditLogReader<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.AUDIT_LOG_READ]);
}

function isSendNotificationKey<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, [capability.Capability.SEND_NOTIFICATION]);
}

function isReadOnly<T extends ApiKeyFields>(apiKey: T | null) {
  return hasExactCapabilities(apiKey, []);
}

function describeCapabilities<T extends ApiKeyFields>(apiKey: T) {
  let capabilities = "Read+Write";
  if (isReadOnly(apiKey)) {
    capabilities = "Read-only";
  } else if (isCASOnly(apiKey)) {
    capabilities = "CAS-only";
  } else if (isRBEOnly(apiKey)) {
    capabilities = "RBE-only";
  } else if (isExecutorKey(apiKey)) {
    capabilities = "Executor";
  } else if (isCacheProxyKey(apiKey)) {
    capabilities = "Cache Proxy";
  } else if (isOrgAdminKey(apiKey)) {
    capabilities = "Org admin";
  } else if (isAuditLogReader(apiKey)) {
    capabilities = "Audit log reader";
  } else if (isSendNotificationKey(apiKey)) {
    capabilities = "Send notifications";
  }
  if (apiKey.visibleToDevelopers) {
    capabilities += " (*)";
  }
  return capabilities;
}

function isExpired(apiKey: api_key.ApiKey): boolean {
  return +apiKey.expiryUsec > 0 && +apiKey.expiryUsec <= Date.now() * 1000;
}

function renderCreation(apiKey: api_key.ApiKey): string | null {
  const metadata = apiKey.creationMetadata;
  if (!metadata) return null;
  const parts = ["Created"];
  if (metadata.createdBy) parts.push(`by ${metadata.createdBy}`);
  if (metadata.createdAt) parts.push(`on ${format.formatDate(timestampToDate(metadata.createdAt))}`);
  if (parts.length == 1) return null;
  return parts.join(" ");
}

function expirationUrgencyClass(apiKey: api_key.ApiKey): string {
  const remainingMs = +apiKey.expiryUsec / 1000 - Date.now();
  const dayMs = 24 * 60 * 60 * 1000;
  if (remainingMs <= dayMs) return "expires-imminently";
  if (remainingMs <= 2 * dayMs) return "expires-very-soon";
  if (remainingMs <= 5 * dayMs) return "expires-soon";
  return "";
}

function renderExpiration(apiKey: api_key.ApiKey, apiKeyValueReadbackEnabled: boolean) {
  if (!+apiKey.expiryUsec) return null;
  if (isExpired(apiKey)) {
    // With readback enabled, the expired state is shown in place of the value.
    return apiKeyValueReadbackEnabled ? null : <span className="api-key-expiration expires-imminently">Expired</span>;
  }
  return (
    <span
      className={`api-key-expiration ${expirationUrgencyClass(apiKey)}`}
      title={format.formatTimestampUsec(apiKey.expiryUsec)}>
      Expires {moment(+apiKey.expiryUsec / 1000).fromNow()}
    </span>
  );
}

// Renders creation and expiration details as a subtitle under the key label.
function renderDetails(apiKey: api_key.ApiKey, apiKeyValueReadbackEnabled: boolean) {
  const creation = renderCreation(apiKey);
  const expiration = renderExpiration(apiKey, apiKeyValueReadbackEnabled);
  if (!creation && !expiration) return null;
  return (
    <div className="api-key-creation-details">
      {creation}
      {creation && expiration && " — "}
      {expiration}
    </div>
  );
}

function expiresInToDuration({ input, unit }: ExpiresIn): google_duration.protobuf.Duration | null {
  if (!input) return null;
  return google_duration.protobuf.Duration.create(secondsToDuration(Number(input) * EXPIRES_IN_UNIT_SECONDS[unit]));
}

function newFormState<T extends ApiKeyFields>(request: T): FormState<T> {
  return {
    isOpen: false,
    isSubmitting: false,
    request,
    expiresIn: DEFAULT_EXPIRES_IN,
  };
}

interface ApiKeyFieldProps {
  apiKey: api_key.ApiKey;
}

interface ApiKeyFieldState {
  isCopied: boolean;
  hideValue: boolean;
  displayValue: string;
}

class ApiKeyFieldInner extends React.Component<ApiKeyFieldProps, ApiKeyFieldState> {
  static INITIAL_STATE: ApiKeyFieldState = {
    isCopied: false,
    hideValue: true,
    displayValue: "••••••••••••••••••••",
  };

  state = ApiKeyFieldInner.INITIAL_STATE;

  private copyTimeout: number | undefined;
  private value: string = this.props.apiKey.value;

  componentWillUnmount() {
    clearTimeout(this.copyTimeout);
  }

  private async retrieveValue() {
    if (this.value) {
      return this.value;
    }
    return rpcService.service.getApiKey({ apiKeyId: this.props.apiKey.id }).then((response) => {
      this.value = response.apiKey?.value ?? "";
      return this.value;
    });
  }

  // onClick handler function for the copy button
  private handleCopyClick() {
    this.retrieveValue()
      .then((val) => {
        copyToClipboard(val);
        this.setState({ isCopied: true }, () => {
          alert_service.success("Copied API key to clipboard");
        });
        clearTimeout(this.copyTimeout);
        this.copyTimeout = window.setTimeout(() => {
          this.setState({ isCopied: false });
        }, 4000);
      })
      .catch((e) => errorService.handleError(e));
  }

  // onClick handler function for the hide/reveal button
  private toggleHideValue() {
    this.retrieveValue()
      .then((val) => {
        this.setState({
          hideValue: !this.state.hideValue,
          displayValue: this.state.hideValue ? val : ApiKeyFieldInner.INITIAL_STATE.displayValue,
        });
      })
      .catch((e) => errorService.handleError(e));
  }

  render() {
    const { isCopied, hideValue, displayValue } = this.state;

    return (
      <div className="api-key-value">
        <span className="display-value" debug-id={hideValue ? undefined : "revealed-api-key"}>
          {displayValue}
        </span>
        <OutlinedButton className="api-key-value-copy icon-button" onClick={this.handleCopyClick.bind(this)}>
          {isCopied ? <Check style={{ stroke: "green" }} /> : <Copy />}
        </OutlinedButton>
        <OutlinedButton className="api-key-value-hide icon-button" onClick={this.toggleHideValue.bind(this)}>
          {hideValue ? <Eye /> : <EyeOff />}
        </OutlinedButton>
      </div>
    );
  }
}

class ApiKeyField extends withKey(ApiKeyFieldInner, (props) => props.apiKey.id) {}
