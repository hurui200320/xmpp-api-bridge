# xmpp-api-bridge
XMPP Bridge.

## Use of Anthropic products is discouraged

The use of Anthropic products is discouraged in this repository. Involvement of Anthropic products is a sufficient—though not mandatory—reason for a maintainer to ignore or close an issue or pull request without further explanation. That said, this policy does not override human judgment: individual maintainers retain full discretion to accept or reject any contribution regardless of whether Anthropic products were used.

> Why? Anthropic has chosen to act in a hostile and toxic way toward open LLM development. Yesterday they sabotaged open LLM development, today they openly restrict users from LLM pretraining research at any scale while exempting their own internal models, tomorrow they might sabotage everything. Who knows. Every AI company is annoying on some level, but Anthropic is the first one that makes me act. [As Philipp Emanuel Weidmann said](https://github.com/p-e-w/heretic/issues/601), controlling the models you use gradually transforms from an issue of Free Speech into an issue of Free Thought. If AI companies are allowed to play god and regulate what you can and cannot build, then so am I here.
>
> You might call this discrimination against Anthropic. Yes, they earned it very hard. So if you feel offended by this, feel free to add me to your Book of Grudges.
>
> Rui Hu

## License

- The server implementation and everything else in this repository is licensed under the
  [GNU Affero General Public License v3.0 or later](LICENSE).
- The design docs and NATS payload schema (`docs/nats-schema.yaml`) are licensed under the
  [Apache License 2.0](LICENSES/Apache-2.0.txt), so that downstream client and SDK authors can build against the wire
  contract without inheriting AGPL obligations.
