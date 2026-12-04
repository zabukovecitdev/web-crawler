import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Switch } from '@/components/ui/switch'

type FieldProps = { id: string; label: string; hint: string; value: string; error: string | null; disabled: boolean; onChange: (value: string) => void }

function hintClass(error: string | null): string {
  return error ? 'text-[13px] text-signal-ink' : 'text-[13px] text-muted-foreground'
}

export function UrlField({ id, label, hint, value, error, disabled, onChange }: FieldProps) {
  return (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      <Input
        id={id}
        type="url"
        autoFocus
        autoComplete="url"
        placeholder="https://docs.example.com"
        value={value}
        disabled={disabled}
        aria-invalid={error ? true : undefined}
        aria-describedby={`${id}-hint`}
        onChange={(event) => onChange(event.target.value)}
      />
      <p id={`${id}-hint`} className={hintClass(error)}>
        {error ?? hint}
      </p>
    </div>
  )
}

export function NumberField({ id, label, hint, value, error, disabled, onChange }: FieldProps) {
  return (
    <div className="flex min-w-0 flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      <Input
        id={id}
        type="number"
        inputMode="numeric"
        value={value}
        disabled={disabled}
        aria-invalid={error ? true : undefined}
        aria-describedby={`${id}-hint`}
        onChange={(event) => onChange(event.target.value)}
      />
      <p id={`${id}-hint`} className={hintClass(error)}>
        {error ?? hint}
      </p>
    </div>
  )
}

type ToggleProps = { id: string; label: string; checked: boolean; disabled: boolean; onChange: (checked: boolean) => void }

export function ToggleField({ id, label, checked, disabled, onChange }: ToggleProps) {
  return (
    <div className="flex items-center gap-3">
      <Switch id={id} checked={checked} disabled={disabled} onCheckedChange={onChange} />
      <Label htmlFor={id} className="text-sm font-normal">
        {label}
      </Label>
    </div>
  )
}
