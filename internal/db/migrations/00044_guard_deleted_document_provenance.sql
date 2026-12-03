-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION guard_deleted_document_provenance() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    removed text;
BEGIN
    FOR removed IN SELECT e.deletion FROM l0_events e
        WHERE e.id = ANY(NEW.l0_refs) ORDER BY e.id FOR SHARE
    LOOP
        IF removed IS NOT NULL THEN
            RAISE EXCEPTION 'document cites deleted provenance' USING ERRCODE = '23514';
        END IF;
    END LOOP;
    RETURN NEW;
END $$;
-- +goose StatementEnd
CREATE TRIGGER deleted_document_provenance BEFORE INSERT OR UPDATE ON l1_docs
    FOR EACH ROW EXECUTE FUNCTION guard_deleted_document_provenance();

-- +goose Down
DROP TRIGGER deleted_document_provenance ON l1_docs;
DROP FUNCTION guard_deleted_document_provenance();
