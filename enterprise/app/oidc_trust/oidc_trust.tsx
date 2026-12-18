import { Lock, Plus, X } from "lucide-react";
import React from "react";
import { User } from "../../../app/auth/auth_service";
import capabilities from "../../../app/capabilities/capabilities";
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
import rpcService from "../../../app/service/rpc_service";
import { BuildBuddyError } from "../../../app/util/errors";
import { capability } from "../../../proto/capability_ts_proto";
import { oidc } from "../../../proto/oidc_ts_proto";

export interface Props {
  user: User;
}

interface State {
  /** The group's trust rules, or null while they load. */
  rules: oidc.TrustRule[] | null;

  formModalOpen: boolean;
  /** The ID of the rule being edited, or "" when creating one. */
  editingRuleId: string;
  form: FormState;
  submitting: boolean;
  error: string;

  /** The rule to confirm deleting, if any. */
  deletingRule: oidc.TrustRule | null;
  deleteSubmitting: boolean;
}

/**
 * OidcTrustComponent lets admins view and manage trust rules, which let CI
 * jobs and other workloads exchange OIDC tokens for short-lived BuildBuddy
 * credentials.
 */
export default class OidcTrustComponent extends React.Component<Props, State> {
  state: State = {
    rules: null,
    formModalOpen: false,
    editingRuleId: "",
    form: newForm(ISSUERS[0]),
    submitting: false,
    error: "",
    deletingRule: null,
    deleteSubmitting: false,
  };

  componentDidMount() {
    this.fetchRules();
  }

  private async fetchRules() {
    try {
      const response = await rpcService.service.listOidcTrustRules(oidc.ListTrustRulesRequest.create());
      this.setState({ rules: response.trustRules });
    } catch (e) {
      errorService.handleError(e);
      this.setState({ rules: [] });
    }
  }

  private onClickCreate() {
    this.setState({ formModalOpen: true, editingRuleId: "", form: newForm(ISSUERS[0]), error: "" });
  }

  private onClickEdit(rule: oidc.TrustRule) {
    this.setState({ formModalOpen: true, editingRuleId: rule.trustRuleId, form: formFromRule(rule), error: "" });
  }

  private onCloseFormModal() {
    if (this.state.submitting) return;
    this.setState({ formModalOpen: false, error: "" });
  }

  private updateForm(update: Partial<FormState>) {
    this.setState((prev) => ({ form: { ...prev.form, ...update } }));
  }

  private onChangeIssuer(e: React.ChangeEvent<HTMLSelectElement>) {
    const issuer = ISSUERS.find((i) => i.id === e.target.value) ?? ISSUERS[0];
    // Keep what the user typed outside of the issuer-specific fields.
    this.setState((prev) => ({
      form: {
        ...newForm(issuer),
        label: prev.form.label,
        cacheAccess: prev.form.cacheAccess,
        capabilities: prev.form.capabilities,
      },
    }));
  }

  private updateCondition(index: number, update: Partial<ConditionRow>) {
    const conditions = this.state.form.conditions.map((c, i) => (i === index ? { ...c, ...update } : c));
    this.updateForm({ conditions });
  }

  private onClickAddCondition() {
    this.updateForm({
      conditions: [...this.state.form.conditions, newConditionRow()],
    });
  }

  private onClickRemoveCondition(index: number) {
    this.updateForm({ conditions: this.state.form.conditions.filter((_, i) => i !== index) });
  }

  private onChangeCacheAccess(cacheAccess: CacheAccess) {
    this.updateForm({ cacheAccess });
  }

  private onToggleCapability(cap: capability.Capability, e: React.ChangeEvent<HTMLInputElement>) {
    const rest = this.state.form.capabilities.filter((c) => c !== cap);
    this.updateForm({ capabilities: e.target.checked ? [...rest, cap] : rest });
  }

  private async onSubmit(e: React.FormEvent) {
    e.preventDefault();
    let trustRule: oidc.TrustRule;
    try {
      trustRule = toTrustRule(this.state.form);
    } catch (e) {
      this.setState({ error: String((e as Error).message) });
      return;
    }

    this.setState({ submitting: true, error: "" });
    try {
      if (this.state.editingRuleId) {
        trustRule.trustRuleId = this.state.editingRuleId;
        await rpcService.service.updateOidcTrustRule(oidc.UpdateTrustRuleRequest.create({ trustRule }));
      } else {
        await rpcService.service.createOidcTrustRule(oidc.CreateTrustRuleRequest.create({ trustRule }));
      }
      this.setState({ formModalOpen: false });
    } catch (e) {
      this.setState({ error: BuildBuddyError.parse(e).description });
      return;
    } finally {
      this.setState({ submitting: false });
    }
    await this.fetchRules();
  }

  private onClickDelete(rule: oidc.TrustRule) {
    this.setState({ deletingRule: rule });
  }

  private onCloseDeleteModal() {
    if (this.state.deleteSubmitting) return;
    this.setState({ deletingRule: null });
  }

  private async onConfirmDelete() {
    const rule = this.state.deletingRule;
    if (!rule) return;
    this.setState({ deleteSubmitting: true });
    try {
      await rpcService.service.deleteOidcTrustRule(
        oidc.DeleteTrustRuleRequest.create({ trustRuleId: rule.trustRuleId })
      );
      this.setState({ deletingRule: null });
    } catch (e) {
      errorService.handleError(e);
    } finally {
      this.setState({ deleteSubmitting: false });
    }
    await this.fetchRules();
  }

  render() {
    return (
      <div className="oidc-trust">
        <div>
          <FilledButton className="big-button" onClick={this.onClickCreate.bind(this)}>
            Create trust rule
          </FilledButton>
        </div>
        {this.renderRules()}
        {this.renderFormModal()}
        {this.renderDeleteModal()}
      </div>
    );
  }

  private renderRules() {
    const rules = this.state.rules;
    if (rules === null) {
      return <div className="loading" />;
    }
    if (rules.length === 0) {
      return (
        <div className="oidc-trust-empty">
          No trust rules yet. Create one to let CI jobs authenticate with their OIDC tokens instead of an API key.
        </div>
      );
    }
    return (
      <div className="oidc-trust-rules">
        {rules.map((rule) => (
          <div className="oidc-trust-rule" key={rule.trustRuleId}>
            <div className="rule-header">
              {rule.label ? (
                <span className="rule-label">{rule.label}</span>
              ) : (
                <span className="rule-label untitled">Untitled rule</span>
              )}
              <span className="rule-issuer">
                {issuerForRule(rule).name} · <span className="monospace">{rule.issuerUrl}</span>
              </span>
            </div>
            <div className="rule-actions">
              <OutlinedButton onClick={this.onClickEdit.bind(this, rule)}>Edit</OutlinedButton>
              <OutlinedButton className="destructive" onClick={this.onClickDelete.bind(this, rule)}>
                Delete
              </OutlinedButton>
            </div>
            <div className="rule-conditions">
              {rule.conditions.map((c, i) => (
                <div className="rule-condition" key={i}>
                  <span className="rule-claim">{c.claim.join(" › ")}</span>
                  <span className="rule-operator">{OPERATOR_LABELS[c.operator] ?? "?"}</span>
                  {c.values.map((v, j) => (
                    <React.Fragment key={j}>
                      {j > 0 && <span className="rule-operator">or</span>}
                      <span className="rule-value">{v}</span>
                    </React.Fragment>
                  ))}
                </div>
              ))}
            </div>
            <div className="rule-capabilities">
              {capabilityLabels(rule.capabilities).map((label) => (
                <span className="rule-capability" key={label}>
                  {label}
                </span>
              ))}
            </div>
          </div>
        ))}
      </div>
    );
  }

  private renderDeleteModal() {
    const rule = this.state.deletingRule;
    return (
      <Modal isOpen={rule !== null} onRequestClose={this.onCloseDeleteModal.bind(this)}>
        <Dialog>
          <DialogHeader>
            <DialogTitle>Delete trust rule</DialogTitle>
          </DialogHeader>
          <DialogBody>
            Are you sure you want to delete {rule?.label ? `the trust rule "${rule.label}"` : "this trust rule"}? Tokens
            that only match this rule will no longer be accepted. Credentials already issued stay valid until they
            expire.
          </DialogBody>
          <DialogFooter>
            <DialogFooterButtons>
              {this.state.deleteSubmitting && <Spinner />}
              <OutlinedButton disabled={this.state.deleteSubmitting} onClick={this.onCloseDeleteModal.bind(this)}>
                Cancel
              </OutlinedButton>
              <FilledButton
                className="destructive"
                disabled={this.state.deleteSubmitting}
                onClick={this.onConfirmDelete.bind(this)}>
                Delete
              </FilledButton>
            </DialogFooterButtons>
          </DialogFooter>
        </Dialog>
      </Modal>
    );
  }

  private renderFormModal() {
    const form = this.state.form;
    const issuer = issuerById(form.issuerId);
    const editing = Boolean(this.state.editingRuleId);
    return (
      <Modal isOpen={this.state.formModalOpen} onRequestClose={this.onCloseFormModal.bind(this)}>
        <Dialog className="oidc-trust-dialog">
          <DialogHeader>
            <DialogTitle>{editing ? "Edit trust rule" : "New trust rule"}</DialogTitle>
          </DialogHeader>
          <form className="oidc-trust-form" onSubmit={this.onSubmit.bind(this)}>
            <DialogBody>
              {this.state.error && <div className="form-error">{this.state.error}</div>}

              <div className="field-container">
                <label className="field-label" htmlFor="oidc-trust-label">
                  Label
                </label>
                <TextInput
                  id="oidc-trust-label"
                  value={form.label}
                  placeholder="Main branch CI"
                  onChange={(e) => this.updateForm({ label: e.target.value })}
                />
              </div>

              <fieldset className="form-section">
                <legend>Issuer</legend>
                <div className="issuer-row">
                  <Select aria-label="Issuer" value={form.issuerId} onChange={this.onChangeIssuer.bind(this)}>
                    {ISSUERS.map((i) => (
                      <Option key={i.id} value={i.id}>
                        {i.name}
                      </Option>
                    ))}
                  </Select>
                  <TextInput
                    aria-label="Issuer URL"
                    className="monospace"
                    value={issuer.url ?? form.issuerUrl}
                    readOnly={issuer.url !== undefined}
                    placeholder="https://issuer.example.com"
                    onChange={(e) => this.updateForm({ issuerUrl: e.target.value })}
                  />
                </div>
                {issuer.url === undefined && (
                  <details className="advanced">
                    <summary>Advanced</summary>
                    <div className="field-container">
                      <label className="field-label" htmlFor="oidc-trust-jwks-url">
                        JWKS URL
                      </label>
                      <TextInput
                        id="oidc-trust-jwks-url"
                        className="monospace"
                        value={form.jwksUrl}
                        placeholder="https://kubernetes.example.com/openid/v1/jwks"
                        onChange={(e) => this.updateForm({ jwksUrl: e.target.value })}
                      />
                      <div className="field-help">
                        Optional. By default, BuildBuddy finds the issuer's public keys through its discovery document.
                        Set this if the issuer doesn't serve that document publicly, or publishes its keys at a
                        non-standard URL.
                      </div>
                    </div>
                  </details>
                )}
              </fieldset>

              <fieldset className="form-section">
                <legend>Conditions</legend>
                <div className="conditions">
                  {issuer.required && this.renderRequiredCondition(issuer.required)}
                  {form.conditions.map((c, i) => this.renderCondition(c, i, issuer.url === undefined))}
                </div>
                <button type="button" className="add-condition-button" onClick={this.onClickAddCondition.bind(this)}>
                  <Plus className="icon" /> Add condition
                </button>
              </fieldset>

              {this.renderCapabilities()}
            </DialogBody>
            <DialogFooter>
              <DialogFooterButtons>
                {this.state.submitting && <Spinner />}
                <OutlinedButton
                  type="button"
                  disabled={this.state.submitting}
                  onClick={this.onCloseFormModal.bind(this)}>
                  Cancel
                </OutlinedButton>
                <FilledButton type="submit" disabled={this.state.submitting}>
                  {editing ? "Save" : "Create"}
                </FilledButton>
              </DialogFooterButtons>
            </DialogFooter>
          </form>
        </Dialog>
      </Modal>
    );
  }

  private renderRequiredCondition(required: RequiredCondition) {
    const form = this.state.form;
    return (
      <div className="condition required-condition">
        <div className="required-condition-hint">
          <Lock className="icon" /> Required
        </div>
        {required.claims.length > 1 ? (
          <Select
            aria-label="Claim"
            className="monospace"
            value={form.requiredClaim}
            onChange={(e) => this.updateForm({ requiredClaim: e.target.value })}>
            {required.claims.map((c) => (
              <Option key={c} value={c}>
                {c}
              </Option>
            ))}
          </Select>
        ) : (
          <TextInput aria-label="Claim" className="monospace" value={required.claims[0]} readOnly />
        )}
        <Select aria-label="Operator" value={oidc.ConditionOperator.IN} disabled>
          <Option value={oidc.ConditionOperator.IN}>{OPERATOR_LABELS[oidc.ConditionOperator.IN]}</Option>
        </Select>
        {this.renderValues(form.requiredValues, (requiredValues) => this.updateForm({ requiredValues }))}
        <div />
      </div>
    );
  }

  /**
   * Renders a condition. If allowNested is set, the claim can be nested, with
   * a box for each key in its path.
   */
  private renderCondition(c: ConditionRow, index: number, allowNested: boolean) {
    return (
      <div className="condition" key={c.key}>
        {this.renderClaim(c.claim, (claim) => this.updateCondition(index, { claim }), allowNested)}
        <Select
          aria-label="Operator"
          value={c.operator}
          onChange={(e) => this.updateCondition(index, { operator: Number(e.target.value) })}>
          {OPERATORS.map((op) => (
            <Option key={op} value={op}>
              {OPERATOR_LABELS[op]}
            </Option>
          ))}
        </Select>
        {this.renderValues(
          c.values,
          (values) => this.updateCondition(index, { values }),
          c.operator === oidc.ConditionOperator.MATCHES_ANY ? "refs/heads/release-*" : ""
        )}
        <OutlinedButton
          type="button"
          className="icon-button remove-condition-button"
          aria-label="Remove condition"
          onClick={this.onClickRemoveCondition.bind(this, index)}>
          <X className="icon" />
        </OutlinedButton>
      </div>
    );
  }

  /** Renders a box for each key in a claim's path, such as kubernetes.io › namespace. */
  private renderClaim(keys: string[], onChange: (keys: string[]) => void, allowNested: boolean) {
    return (
      <div className="claim-keys">
        {keys.map((k, i) => (
          <div className="claim-key" key={i}>
            {i > 0 && <span className="claim-key-separator">›</span>}
            <TextInput
              aria-label={i === 0 ? "Claim" : `Nested key ${i}`}
              className="monospace"
              value={k}
              placeholder={i === 0 ? "claim" : "nested key"}
              onChange={(e) => onChange(keys.map((old, j) => (j === i ? e.target.value : old)))}
            />
            {i > 0 && (
              <button
                type="button"
                className="remove-value-button"
                aria-label="Remove nested key"
                onClick={() => onChange(keys.filter((_, j) => j !== i))}>
                <X className="icon" />
              </button>
            )}
          </div>
        ))}
        {allowNested && (
          <button type="button" className="add-value-button" onClick={() => onChange([...keys, ""])}>
            <Plus className="icon" /> Nested key
          </button>
        )}
      </div>
    );
  }

  /** Renders a box for each of a condition's values, which match if any of them do. */
  private renderValues(values: string[], onChange: (values: string[]) => void, placeholder = "") {
    return (
      <div className="condition-values">
        {values.map((v, i) => (
          <div className="condition-value" key={i}>
            <TextInput
              aria-label={`Value ${i + 1}`}
              className="monospace"
              value={v}
              placeholder={placeholder}
              onChange={(e) => onChange(values.map((old, j) => (j === i ? e.target.value : old)))}
            />
            {values.length > 1 && (
              <button
                type="button"
                className="remove-value-button"
                aria-label="Remove value"
                onClick={() => onChange(values.filter((_, j) => j !== i))}>
                <X className="icon" />
              </button>
            )}
          </div>
        ))}
        <button type="button" className="add-value-button" onClick={() => onChange([...values, ""])}>
          <Plus className="icon" /> Add value
        </button>
      </div>
    );
  }

  private renderCapabilities() {
    const form = this.state.form;
    return (
      <fieldset className="form-section">
        <legend>Capabilities</legend>
        <div className="capability-group-header">Cache access</div>
        {CACHE_ACCESS_OPTIONS.map((o) => (
          <label key={o.value} className="checkbox-row">
            <input
              type="radio"
              checked={form.cacheAccess === o.value}
              onChange={this.onChangeCacheAccess.bind(this, o.value)}
            />
            <span>{o.label}</span>
          </label>
        ))}
        <div className="capability-group-header">Other</div>
        {OTHER_CAPABILITIES.filter((o) => o.enabled()).map((o) => (
          <label key={o.capability} className="checkbox-row">
            <input
              type="checkbox"
              checked={form.capabilities.includes(o.capability)}
              onChange={this.onToggleCapability.bind(this, o.capability)}
            />
            <span>{o.label}</span>
          </label>
        ))}
      </fieldset>
    );
  }
}

/** A condition that rules on a shared issuer must have. */
interface RequiredCondition {
  /** The rule needs an IN condition on one of these claims. */
  claims: string[];
}

interface IssuerPreset {
  id: string;
  name: string;
  /** The issuer's URL, or undefined if the user enters it. */
  url?: string;
  /**
   * Set for issuers that all of a platform's customers share, whose URL
   * doesn't identify the customer.
   */
  required?: RequiredCondition;
}

const CUSTOM_ISSUER_ID = "custom";

const ISSUERS: IssuerPreset[] = [
  {
    id: "github",
    name: "GitHub Actions",
    url: "https://token.actions.githubusercontent.com",
    required: {
      claims: ["repository_id", "repository_owner_id"],
    },
  },
  {
    id: "gitlab",
    name: "GitLab",
    url: "https://gitlab.com",
    required: {
      claims: ["project_id", "namespace_id"],
    },
  },
  {
    id: "buildkite",
    name: "Buildkite",
    url: "https://agent.buildkite.com",
    required: {
      claims: ["pipeline_id", "organization_id"],
    },
  },
  {
    id: "google",
    name: "Google Cloud",
    url: "https://accounts.google.com",
    required: {
      claims: ["sub"],
    },
  },
  {
    id: CUSTOM_ISSUER_ID,
    name: "Other issuer",
  },
];

function issuerById(id: string): IssuerPreset {
  return ISSUERS.find((i) => i.id === id) ?? ISSUERS[0];
}

/**
 * Returns the preset for a saved rule's issuer, or the "Other issuer" preset if
 * the rule's issuer isn't one of the presets. A rule with a JWKS URL counts as
 * another issuer too, since only that preset has a field for it.
 */
function issuerForRule(rule: oidc.TrustRule): IssuerPreset {
  return ISSUERS.find((i) => i.url === rule.issuerUrl && !rule.jwksUrl) ?? issuerById(CUSTOM_ISSUER_ID);
}

const OPERATORS = [oidc.ConditionOperator.IN, oidc.ConditionOperator.NOT_IN, oidc.ConditionOperator.MATCHES_ANY];

const OPERATOR_LABELS: Record<number, string> = {
  [oidc.ConditionOperator.IN]: "is one of",
  [oidc.ConditionOperator.NOT_IN]: "is not one of",
  [oidc.ConditionOperator.MATCHES_ANY]: "matches pattern",
};

type CacheAccess = "read" | "cas" | "rbe" | "write";

/** The cache access levels, which are mutually exclusive. */
const CACHE_ACCESS_OPTIONS: Array<{ value: CacheAccess; label: string; capabilities: capability.Capability[] }> = [
  { value: "read", label: "Read-only", capabilities: [] },
  { value: "cas", label: "CAS write", capabilities: [capability.Capability.CAS_WRITE] },
  {
    value: "rbe",
    label: "CAS write, and AC write from RBE",
    capabilities: [capability.Capability.CAS_WRITE, capability.Capability.RBE_CACHE_WRITE],
  },
  { value: "write", label: "AC and CAS write", capabilities: [capability.Capability.CACHE_WRITE] },
];

/** Returns the cache access level that a rule's capabilities grant. */
function cacheAccessOf(caps: capability.Capability[]): CacheAccess {
  if (caps.includes(capability.Capability.CACHE_WRITE)) return "write";
  if (caps.includes(capability.Capability.RBE_CACHE_WRITE)) return "rbe";
  if (caps.includes(capability.Capability.CAS_WRITE)) return "cas";
  return "read";
}

const CACHE_CAPABILITIES = [
  capability.Capability.CACHE_WRITE,
  capability.Capability.CAS_WRITE,
  capability.Capability.RBE_CACHE_WRITE,
];

/** Returns labels for a rule's capabilities, starting with its cache access. */
function capabilityLabels(caps: capability.Capability[]): string[] {
  const cacheAccess = CACHE_ACCESS_OPTIONS.find((o) => o.value === cacheAccessOf(caps));
  const labels = cacheAccess ? [cacheAccess.label] : [];
  for (const cap of caps) {
    if (CACHE_CAPABILITIES.includes(cap)) continue;
    labels.push(OTHER_CAPABILITIES.find((o) => o.capability === cap)?.label ?? capability.Capability[cap]);
  }
  return labels;
}

const OTHER_CAPABILITIES: Array<{
  capability: capability.Capability;
  label: string;
  enabled: () => boolean;
}> = [
  {
    capability: capability.Capability.REGISTER_EXECUTOR,
    label: "Register executors",
    enabled: () => capabilities.executorKeyCreation,
  },
  {
    capability: capability.Capability.REGISTER_CACHE_PROXY,
    label: "Register cache proxies",
    enabled: () => capabilities.cacheProxyKeyCreation,
  },
  {
    capability: capability.Capability.ORG_ADMIN,
    label: "Org admin",
    enabled: () => Boolean(capabilities.config.orgAdminApiKeyCreationEnabled),
  },
  {
    capability: capability.Capability.AUDIT_LOG_READ,
    label: "Audit log reader",
    enabled: () => Boolean(capabilities.config.auditLogsUiEnabled),
  },
  {
    capability: capability.Capability.SEND_NOTIFICATION,
    label: "Send notifications",
    enabled: () => true,
  },
];

interface ConditionRow {
  /** A stable React key, since rows can be removed from the middle. */
  key: number;
  /** The keys of the claim's path, more than one for a nested claim. */
  claim: string[];
  operator: oidc.ConditionOperator;
  values: string[];
}

interface FormState {
  label: string;
  issuerId: string;
  /** The issuer URL, for issuers without a preset URL. */
  issuerUrl: string;
  jwksUrl: string;
  /** The claim and values of the issuer's required condition, if it has one. */
  requiredClaim: string;
  requiredValues: string[];
  conditions: ConditionRow[];
  /** The chosen cache access level, or null until the user picks one. */
  cacheAccess: CacheAccess | null;
  /** Capabilities other than cache access. */
  capabilities: capability.Capability[];
}

function newForm(issuer: IssuerPreset): FormState {
  return {
    label: "",
    issuerId: issuer.id,
    issuerUrl: "",
    jwksUrl: "",
    requiredClaim: issuer.required?.claims[0] ?? "",
    requiredValues: [""],
    // Shared issuers start with their required condition. Other issuers start
    // with an empty one to fill in.
    conditions: issuer.required ? [] : [newConditionRow()],
    cacheAccess: null,
    capabilities: [],
  };
}

/** Returns a form for editing a saved rule. */
function formFromRule(rule: oidc.TrustRule): FormState {
  const issuer = issuerForRule(rule);
  const form = newForm(issuer);
  form.label = rule.label;
  if (issuer.url === undefined) {
    form.issuerUrl = rule.issuerUrl;
    form.jwksUrl = rule.jwksUrl;
  }

  let conditions = rule.conditions;
  const required = issuer.required;
  if (required) {
    const i = conditions.findIndex(
      (c) => c.operator === oidc.ConditionOperator.IN && c.claim.length === 1 && required.claims.includes(c.claim[0])
    );
    if (i >= 0) {
      form.requiredClaim = conditions[i].claim[0];
      form.requiredValues = [...conditions[i].values];
      conditions = conditions.filter((_, j) => j !== i);
    }
  }
  form.conditions = conditions.map((c) => ({
    key: nextConditionKey++,
    claim: [...c.claim],
    operator: c.operator,
    values: c.values.length ? [...c.values] : [""],
  }));

  form.cacheAccess = cacheAccessOf(rule.capabilities);
  form.capabilities = rule.capabilities.filter((c) => !CACHE_CAPABILITIES.includes(c));
  return form;
}

let nextConditionKey = 0;

function newConditionRow(): ConditionRow {
  return { key: nextConditionKey++, claim: [""], operator: oidc.ConditionOperator.IN, values: [""] };
}

/** Converts the form to a trust rule, throwing an error if it's incomplete. */
function toTrustRule(form: FormState): oidc.TrustRule {
  const issuer = issuerById(form.issuerId);
  const issuerUrl = (issuer.url ?? form.issuerUrl).trim();
  if (!issuerUrl) {
    throw new Error("Enter the issuer's URL.");
  }

  const conditions: oidc.Condition[] = [];
  if (issuer.required) {
    const values = nonEmptyValues(form.requiredValues);
    if (values.length === 0) {
      throw new Error(`Enter at least one ${form.requiredClaim} for the required condition.`);
    }
    conditions.push(
      oidc.Condition.create({ claim: [form.requiredClaim], operator: oidc.ConditionOperator.IN, values })
    );
  }
  for (const row of form.conditions) {
    const claim = row.claim.map((k) => k.trim());
    if (claim.some((k) => !k)) {
      throw new Error("Fill in each condition's claim, or remove empty nested keys.");
    }
    const values = nonEmptyValues(row.values);
    if (values.length === 0) {
      throw new Error(`Enter at least one value for ${claim.join(" › ")}.`);
    }
    conditions.push(oidc.Condition.create({ claim, operator: row.operator, values }));
  }
  if (conditions.length === 0) {
    throw new Error("Add at least one condition, so the rule doesn't accept every token from the issuer.");
  }
  const cacheAccess = CACHE_ACCESS_OPTIONS.find((o) => o.value === form.cacheAccess);
  if (!cacheAccess) {
    throw new Error("Choose the credential's cache access.");
  }

  return oidc.TrustRule.create({
    label: form.label.trim(),
    issuerUrl,
    jwksUrl: issuer.url === undefined ? form.jwksUrl.trim() : "",
    conditions,
    capabilities: [...cacheAccess.capabilities, ...form.capabilities],
  });
}

/** Returns the values the user entered, ignoring empty boxes. */
function nonEmptyValues(values: string[]): string[] {
  return values.map((v) => v.trim()).filter((v) => v);
}
