-- revision: index-the-widgets-1
-- transaction-support: unsupported

CREATE INDEX CONCURRENTLY widgets_label ON widgets (label);
