export default function JsonViewer({ value }) {
  if (!value) return null;
  return <pre className="json-viewer">{JSON.stringify(value, null, 2)}</pre>;
}
