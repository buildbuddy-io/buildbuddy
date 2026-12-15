import React from "react";
import common from "../../css/common.module.css";
import styles from "../../pages/contact.module.css";
import { sendJobApplicationMessage } from "../../util/message";

let form = {
  firstName: React.createRef<HTMLInputElement>(),
  lastName: React.createRef<HTMLInputElement>(),
  email: React.createRef<HTMLInputElement>(),
  location: React.createRef<HTMLInputElement>(),
  linkedin: React.createRef<HTMLInputElement>(),
  github: React.createRef<HTMLInputElement>(),
  blurb: React.createRef<HTMLTextAreaElement>(),
  button: React.createRef<HTMLButtonElement>(),
};

const MAX_BLURB_WORDS = 500;

type Errors = { name?: string; email?: string; location?: string; blurb?: string };

function countWords(text: string): number {
  const trimmed = text.trim();
  return trimmed ? trimmed.split(/\s+/).length : 0;
}

function validate(): Errors {
  const errors: Errors = {};
  const firstName = form.firstName.current?.value?.trim() || "";
  const lastName = form.lastName.current?.value?.trim() || "";
  const email = form.email.current?.value?.trim() || "";

  if (!firstName || !lastName) {
    errors.name = "First and last name are required";
  }
  if (!email) {
    errors.email = "Email is required";
  } else if (!email.includes("@")) {
    errors.email = "Please enter a valid email address";
  }
  if (!form.location.current?.value?.trim()) {
    errors.location = "Location is required";
  }
  if (countWords(form.blurb.current?.value || "") > MAX_BLURB_WORDS) {
    errors.blurb = `Please keep your note to ${MAX_BLURB_WORDS} words or less.`;
  }
  return errors;
}

function Component() {
  const [errors, setErrors] = React.useState<Errors>({});

  const handleSubmit = () => {
    const newErrors = validate();
    setErrors(newErrors);
    if (Object.keys(newErrors).length > 0) {
      return;
    }
    sendMessage();
  };

  return (
    <div className={styles.form}>
      {(errors.name || errors.email || errors.location || errors.blurb) && (
        <div className={`${styles.errorSummary} ${styles.span2}`}>
          {errors.name && <div>{errors.name}</div>}
          {errors.email && <div>{errors.email}</div>}
          {errors.location && <div>{errors.location}</div>}
          {errors.blurb && <div>{errors.blurb}</div>}
        </div>
      )}
      <input
        ref={form.firstName}
        placeholder="First name"
        className={errors.name && !form.firstName.current?.value.trim() ? styles.inputError : ""}
      />
      <input
        ref={form.lastName}
        placeholder="Last name"
        className={errors.name && !form.lastName.current?.value.trim() ? styles.inputError : ""}
      />
      <input ref={form.email} placeholder="Email address" className={errors.email ? styles.inputError : ""} />
      <input ref={form.location} placeholder="Location" className={errors.location ? styles.inputError : ""} />
      <input ref={form.linkedin} placeholder="[Optional] LinkedIn Profile" />
      <input ref={form.github} placeholder="[Optional] Github Profile" />
      <textarea
        ref={form.blurb}
        className={`${styles.span2} ${errors.blurb ? styles.inputError : ""}`}
        style={{ minHeight: 200 }}
        placeholder={`[Optional] Anything else? (max ${MAX_BLURB_WORDS} words)`}
      />
      <button
        ref={form.button}
        onClick={handleSubmit}
        className={`${common.button} ${common.buttonPrimary} ${styles.span2}`}>
        Submit Application
      </button>
    </div>
  );
}

function sendMessage() {
  const fields: [string, string][] = [
    ["URL", window.location.href],
    ["Name", `${form.firstName.current?.value.trim() ?? ""} ${form.lastName.current?.value.trim() ?? ""}`],
    ["Email", form.email.current?.value ?? ""],
    ["Location", form.location.current?.value ?? ""],
    ["LinkedIn", form.linkedin.current?.value ?? ""],
    ["Github", form.github.current?.value ?? ""],
    ["Blurb", form.blurb.current?.value ?? ""],
  ];
  const lines = fields.filter(([, value]) => value.trim()).map(([label, value]) => `${label}: ${value.trim()}`);
  sendJobApplicationMessage(["New Job Application!", ...lines].join("\n"));

  form.firstName.current.disabled = true;
  form.lastName.current.disabled = true;
  form.email.current.disabled = true;
  form.location.current.disabled = true;
  form.linkedin.current.disabled = true;
  form.github.current.disabled = true;
  form.blurb.current.disabled = true;

  form.button.current.innerText = "Application Submitted!";
  form.button.current.disabled = true;
}

export default Component;
