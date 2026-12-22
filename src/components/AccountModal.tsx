import { useMemo, useRef, useState } from "react";
import { useVenueSchemas } from "../hooks/useVenueSchemas";
import type { AccountView, CredentialMap, VenueSchemaField } from "../lib/types";
import { useAccountStore } from "../store/useAccountStore";
import { useAccountUiStore } from "../store/useAccountUiStore";
import { toast } from "../store/useToastStore";
import { Button, Input, Modal, SelectDropdown } from "./ui";

type Props = {
  open: boolean;
  editing: AccountView | null;
  onClose: () => void;
};

export function validateField(field: VenueSchemaField, raw: string): string | null {
  const value = raw.trim();
  if (field.required && value === "") return `请填写${field.label}`;
  if (value === "") return null;
  if (field.kind === "number") {
    const n = Number(value);
    if (!Number.isFinite(n) || !Number.isInteger(n)) return `${field.label} 必须是整数`;
    if (field.min !== undefined && n < field.min) return `${field.label} 不能小于 ${field.min}`;
    if (field.max !== undefined && n > field.max) return `${field.label} 不能大于 ${field.max}`;
    if (field.forbidden?.includes(n)) return `${field.label} 的值 ${n} 不可用`;
  }
  return null;
}

export type AccountPayloadInput = {
  isEdit: boolean;
  label: string;
  makerFeePct: string;
  takerFeePct: string;
  fields: VenueSchemaField[];
  getRawValue: (f: VenueSchemaField) => string;
};

export type AccountPayloadResult =
  | {
      ok: true;
      label: string;
      makerFeePct: number;
      takerFeePct: number;
      credentials: CredentialMap | null;
    }
  | {
      ok: false;
      fieldErrors: Record<string, string>;
      formError: string | null;
    };

/** Pure validator & payload builder for AccountModal (enforces edit-mode all-or-nothing credentials). */
export function buildAccountPayload({
  isEdit,
  label,
  makerFeePct,
  takerFeePct,
  fields,
  getRawValue,
}: AccountPayloadInput): AccountPayloadResult {
  const errors: Record<string, string> = {};
  if (label.trim() === "") errors.label = "请填写账户名";
  const parsedMakerFee = makerFeePct.trim() === "" ? 0 : Number(makerFeePct.trim());
  const parsedTakerFee = takerFeePct.trim() === "" ? 0 : Number(takerFeePct.trim());
  if (!Number.isFinite(parsedMakerFee) || parsedMakerFee < -0.5 || parsedMakerFee > 10) {
    errors.makerFeePct = "Maker 费率需在 -0.5% ~ 10% 之间";
  }
  if (!Number.isFinite(parsedTakerFee) || parsedTakerFee < 0 || parsedTakerFee > 10) {
    errors.takerFeePct = "Taker 费率需在 0% ~ 10% 之间";
  }
  const filled = fields.filter((f) => getRawValue(f).trim() !== "");
  let credentials: CredentialMap | null = null;
  let formError: string | null = null;

  if (!isEdit || filled.length > 0) {
    for (const f of fields) {
      const err = validateField(f, getRawValue(f));
      if (err) errors[f.key] = err;
    }
    if (Object.keys(errors).length > 0) {
      if (isEdit && errors.label === undefined) {
        formError = "更新凭证时请填写完整。";
      }
      return { ok: false, fieldErrors: errors, formError };
    }
    credentials = {};
    for (const f of fields) {
      const raw = getRawValue(f).trim();
      credentials[f.key] = f.kind === "number" ? Number(raw) : raw;
    }
  }
  if (Object.keys(errors).length > 0) {
    return { ok: false, fieldErrors: errors, formError };
  }
  return {
    ok: true,
    label: label.trim(),
    makerFeePct: parsedMakerFee,
    takerFeePct: parsedTakerFee,
    credentials,
  };
}

/** Route a credential field edit so `password` secrets stay in component-local state and never enter `useAccountUiStore`. */
export function routeAccountFieldInput(
  field: VenueSchemaField,
  value: string,
  setSecret: (key: string, v: string) => void,
  setPublic: (key: string, v: string) => void,
): void {
  if (field.kind === "password") {
    setSecret(field.key, value);
  } else {
    setPublic(field.key, value);
  }
}

function fieldForBackendError(message: string, fields: VenueSchemaField[]): string | null {
  if (message.includes("账户名")) return "label";
  if (message.includes("Maker")) return "makerFeePct";
  if (message.includes("Taker")) return "takerFeePct";
  const hit = fields.find((f) => message.includes(f.label));
  return hit ? hit.key : null;
}

/** Centered add / edit account modal; draft persists in useAccountUiStore across page switches. */
export default function AccountModal({ open, editing, onClose }: Props) {
  const create = useAccountStore((s) => s.create);
  const update = useAccountStore((s) => s.update);
  const label = useAccountUiStore((s) => s.label);
  const exchangeId = useAccountUiStore((s) => s.exchangeId);
  const makerFeePct = useAccountUiStore((s) => s.makerFeePct);
  const takerFeePct = useAccountUiStore((s) => s.takerFeePct);
  const values = useAccountUiStore((s) => s.values);
  const setLabel = useAccountUiStore((s) => s.setLabel);
  const setExchangeId = useAccountUiStore((s) => s.setExchangeId);
  const setMakerFeePct = useAccountUiStore((s) => s.setMakerFeePct);
  const setTakerFeePct = useAccountUiStore((s) => s.setTakerFeePct);
  const setFieldValue = useAccountUiStore((s) => s.setFieldValue);

  const isEdit = editing !== null;
  const { schemas, loading: schemasLoading, error: schemasError, fetchSchemas } = useVenueSchemas();

  // Keep password/secret inputs strictly in component-local state (never persisted in Zustand).
  const [secretValues, setSecretValues] = useState<Record<string, string>>({});
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formError, setFormError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const submittingRef = useRef(false);

  const def = useMemo(
    () =>
      schemas?.find((e) => e.id === exchangeId) ??
      (!isEdit ? schemas?.[0] : undefined),
    [schemas, exchangeId, isEdit],
  );
  const fields = def?.fields ?? [];

  const getRawValue = (f: VenueSchemaField) =>
    f.kind === "password" ? (secretValues[f.key] ?? "") : (values[f.key] ?? "");

  function close() {
    if (submittingRef.current) return;
    setSecretValues({});
    setFieldErrors({});
    setFormError(null);
    setSubmitting(false);
    onClose();
  }

  function pickExchange(id: string) {
    if (isEdit) return;
    setExchangeId(id);
    setSecretValues({});
    setFieldErrors({});
  }

  async function submit() {
    if (submittingRef.current) return;
    setFieldErrors({});
    setFormError(null);
    if (!def) {
      setFormError("交易所信息加载中，请稍后再试");
      return;
    }
    const built = buildAccountPayload({
      isEdit,
      label,
      makerFeePct,
      takerFeePct,
      fields,
      getRawValue,
    });
    if (!built.ok) {
      setFieldErrors(built.fieldErrors);
      setFormError(built.formError);
      return;
    }

    submittingRef.current = true;
    setSubmitting(true);
    let ok = false;
    try {
      ok = isEdit
        ? await update(
            editing.id,
            built.label,
            exchangeId,
            built.credentials,
            built.makerFeePct,
            built.takerFeePct,
          )
        : await create(
            built.label,
            def.id,
            built.credentials ?? {},
            built.makerFeePct,
            built.takerFeePct,
          );
    } finally {
      submittingRef.current = false;
      setSubmitting(false);
    }
    if (ok) {
      close();
    } else {
      const backendError = useAccountStore.getState().error ?? "保存失败";
      toast.error(backendError);
      const fieldKey = fieldForBackendError(backendError, fields);
      if (fieldKey) {
        setFieldErrors({ [fieldKey]: backendError });
      } else {
        setFormError(backendError);
      }
    }
  }

  const labelCls = "block text-xs text-ds-text-2 mb-1.5";

  return (
    <Modal
      open={open}
      title={isEdit ? "编辑账户" : "添加账户"}
      onClose={close}
      size="md"
      footer={
        <>
          <Button variant="secondary" onClick={close} disabled={submitting}>
            取消
          </Button>
          <Button onClick={() => void submit()} loading={submitting} disabled={!def}>
            {isEdit ? "保存修改" : "添加账户"}
          </Button>
        </>
      }
    >
      <div className="grid grid-cols-2 gap-4">
        <div className="space-y-4 min-w-0">
          <div>
            <label className={labelCls}>账户名</label>
            <Input
              value={label}
              onChange={(e) => setLabel(e.target.value)}
              placeholder="例如：主账户"
              error={fieldErrors.label}
            />
          </div>
          <div>
            <label className={labelCls}>交易所</label>
            <SelectDropdown
              options={(schemas ?? []).map((e) => ({ value: e.id, label: e.name }))}
              value={exchangeId || def?.id || ""}
              onChange={pickExchange}
              disabled={isEdit || schemasLoading}
            />
            {isEdit ? (
              <p className="text-xs text-ds-text-3 mt-1.5">
                交易所创建后不可修改；如需更换，请删除后重新创建。
              </p>
            ) : (
              def?.note && <p className="text-xs text-ds-text-3 mt-1.5">{def.note}</p>
            )}
          </div>
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={labelCls}>Maker 费率（M）</label>
              <Input
                type="number"
                step="any"
                max="10"
                suffix="%"
                value={makerFeePct}
                onChange={(e) => setMakerFeePct(e.target.value)}
                placeholder="0"
                error={fieldErrors.makerFeePct}
              />
            </div>
            <div>
              <label className={labelCls}>Taker 费率（T）</label>
              <Input
                type="number"
                step="any"
                min="0"
                max="10"
                suffix="%"
                value={takerFeePct}
                onChange={(e) => setTakerFeePct(e.target.value)}
                placeholder="0"
                error={fieldErrors.takerFeePct}
              />
            </div>
          </div>
          <p className="text-xs text-ds-text-3 -mt-2 leading-relaxed">
            挂单（Maker）与吃单（Taker）手续费百分比
            <br />
            例如 0.025% = 2.5 bps，所有策略自动读取
          </p>
          {isEdit && (
            <div className="rounded-ds-sm bg-ds-bg-2 border border-ds-line p-3 text-xs text-ds-text-3 space-y-2">
              <dl className="grid grid-cols-[1fr_auto] gap-x-4 gap-y-1.5 items-start">
                <div className="min-w-0">
                  <dt className="text-ds-text-3">标识</dt>
                  <dd className="num text-ds-text-2 mt-0.5 space-y-0.5 break-all">
                    {editing.maskedIdentifier.split(" · ").map((part, idx) => (
                      <div key={idx}>{part}</div>
                    ))}
                  </dd>
                </div>
                <div className="text-left">
                  <dt className="text-ds-text-3">凭证状态</dt>
                  <dd className="text-ds-text-2 mt-0.5 whitespace-nowrap">
                    {editing.credentialConfigured ? "已配置" : "未配置"}
                  </dd>
                </div>
              </dl>
              <p className="leading-relaxed">
                凭证输入框留空表示保留原凭证
                <br />
                填写则需填写完整并整体替换
              </p>
            </div>
          )}
        </div>

        <div className="space-y-4 min-w-0">
          {schemasError && !schemas ? (
            <div>
              <p className="text-xs text-ds-down leading-relaxed">
                交易所信息加载失败：{schemasError}
              </p>
              <Button
                variant="secondary"
                size="sm"
                className="mt-2"
                onClick={() => void fetchSchemas()}
              >
                重试
              </Button>
            </div>
          ) : !def ? (
            <p className="text-xs text-ds-text-3">交易所信息加载中…</p>
          ) : (
            fields.map((f) => (
              <div key={f.key}>
                <label className={labelCls}>
                  {f.label}
                  {f.required && <span className="text-ds-text-3"> *</span>}
                </label>
                <Input
                  type={f.kind === "password" ? "password" : f.kind === "number" ? "number" : "text"}
                  value={getRawValue(f)}
                  autoComplete="off"
                  onChange={(e) =>
                    routeAccountFieldInput(
                      f,
                      e.target.value,
                      (k, v) => setSecretValues((s) => ({ ...s, [k]: v })),
                      setFieldValue,
                    )
                  }
                  placeholder={isEdit ? "留空保留原凭证" : undefined}
                  error={fieldErrors[f.key]}
                />
                {f.hint && <p className="text-xs text-ds-text-3 mt-1">{f.hint}</p>}
              </div>
            ))
          )}
          <p className="text-xs text-ds-text-3 leading-relaxed">
            凭证只会加密保存在本机 ./data/vault.enc
            <br />
            不会上传或写入数据库明文
          </p>
        </div>
      </div>

      {formError && (
        <div className="mt-4 text-xs text-ds-down bg-ds-panel border border-ds-down/40 rounded-ds-sm px-3 py-2">
          {formError}
        </div>
      )}
    </Modal>
  );
}
