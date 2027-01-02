// Rebuild a materialized view from the saved journal whenever the plan asks for a restart.
export default function open() {
  const journal = [];
  const view = new Map();
  function update(row) {
    const tenant = row.tenant ?? '';
    let events = view.get(tenant);
    if (!events) {
      events = new Map();
      view.set(tenant, events);
    }
    const current = events.get(row.id);
    if (!current || row.revision > current.revision) {
      events.set(row.id, row);
    }
  }
  return {
    apply(row) {
      journal.push(row);
      update(row);
    },
    restart() {
      view.clear();
      for (const row of journal) {
        update(row);
      }
    },
    *read() {
      for (const events of view.values()) {
        for (const row of events.values()) {
          if (!row.deleted) yield row;
        }
      }
    },
  };
}
