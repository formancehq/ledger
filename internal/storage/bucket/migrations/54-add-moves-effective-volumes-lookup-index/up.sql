create index {{ if not .Transactional }}concurrently{{end}} moves_effective_volumes_lookup on "{{.Schema}}".moves (ledger, accounts_address, asset, effective_date desc, seq desc);
