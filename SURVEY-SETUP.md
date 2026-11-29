# LIBASE LINEアンケート

既存の libase-gacha、Render、PostgreSQL、Shopify Flow、CRM PLUS on LINEを使用する。

## RenderとShopifyアプリ

1. GitHubの変更を既存のRenderサービスにデプロイする。アンケートは `LIBASE_SURVEY_ENABLED=true` まで無効。
2. Shopifyの既存アプリで App proxy のストアフロント側を `/apps/libase-survey`、転送先を `https://libase-gacha.onrender.com/survey` に設定する。既存のプロキシがある場合はURLを変更する前に利用状況を確認する。カスタムアプリ用クライアントシークレットと既存の `SHOPIFY_CLIENT_SECRET` が異なるときは、Renderで `LIBASE_SURVEY_PROXY_SECRET` にアンケート用アプリのシークレットを設定する。Shopify管理APIの実行には既存のアクセストークンを使用する。
3. アプリに `read_customers`、`write_customers`、`read_discounts`、`write_discounts`、App proxy設定に必要な `write_app_proxy` が付与されていることを確認する。顧客アカウントのログイン後、ストア側プロキシが署名済みの顧客IDを返すことをテストする。
4. Renderの既存 `DATABASE_URL` を再利用する。アンケート用テーブルは初回アクセス時に自動作成する。運用画面は `https://libase-gacha.onrender.com/admin/survey`。アンケート専用の環境変数 `LIBASE_SURVEY_ADMIN_PASSWORD` に16文字以上のパスワードを設定する。ユーザー名は `admin`。
5. テスト時はRenderで `LIBASE_SURVEY_TEST_CUSTOMER_ID` にストアのLINE連携済みテスト顧客IDを設定し、`LIBASE_SURVEY_ENABLED=true` で反映する。検証後、テスト顧客限定の環境変数を解除する。

## Shopify FlowとCRM PLUS on LINE

1. 「Customer tags added」で始まる下書きを作る。今回追加されたタグのリストに `libase-survey-coupon-ready` が含まれる条件を設定する。顧客の現在の全タグを対象にすると、別のタグが後から追加された際にも配信される。顧客の現在のタグに `line` が含まれる条件も確認する。
2. CRM PLUS on LINEの通常のメッセージ配信アクションを選び、対象はトリガーの顧客IDにする。テキストまたはボタンで次のURLを案内する。

   https://libase.shop/apps/libase-survey/coupon

   配信文「LIBASEアンケートにご回答いただきありがとうございます。7日間使える500円引きクーポンをご用意しました。受け取りはこちらから」

   リンクを開くと、ログイン中の回答者に本人の割引コードと期限を表示する。コードをLINE本文に差し込む構成を採る場合、Shopifyの顧客メタフィールド `libase.survey_coupon` と `libase.survey_coupon_expires` を配信アクションの変数選択から確認する。
3. テスト顧客で、回答 → Shopifyタグ → 顧客限定の500円引き割引 → Flow実行 → LINE受信 → リンクから割引適用を確認する。続けて再回答し、同じ割引が維持され、LINE配信が再度発生しないことを確認する。
4. 現行のLINE連携直後のクーポン配信を、アンケート案内へ切り替える。本番URLは https://libase.shop/apps/libase-survey 。マイページに案内リンクを追加し、LINE連携済みの既存会員も回答できるようにする。本番切替は手順3の確認後に行う。

## 管理画面

回答の件数、タグ別人数、Shopify同期待ち、配信処理への連携件数を確認できる。配信処理への連携はShopifyでのタグ付与を示す。実際の配信結果はFlowおよびCRM PLUSのログで確認する。

管理者は質問文、選択肢、選択肢ごとのタグを編集できる。タグの完全名は `libase-survey:<質問ID>:<タグ末尾>`。過去の回答とタグは回答者が再回答したときに更新される。商品案内はShopify顧客セグメントを作り、CRM PLUSからそのセグメントを選択する。

日付は月日のみ。回答を編集してもクーポンの発行条件や期限は更新されない。他の割引との併用なし。回答・割引の再連携待ちはRender稼働中に再試行する。

## LINEアプリ内で回答する導線（LIFF）

1. LIBASEのCRM PLUS on LINEで使用中のLINEログインチャネルに、LIFFアプリを追加する。エンドポイントは `https://libase-gacha.onrender.com/survey-line/start`。画面サイズはFull、スコープは `openid`。
2. Renderに `LIBASE_SURVEY_LINE_CHANNEL_ID` と `LIBASE_SURVEY_LIFF_ID` を登録する。チャネルシークレットやアクセストークンの追加設定は不要。設定が入るまでLIFF経路は無効。
3. LINEアプリ内で発行されたIDトークンをLINEの公式APIで検証し、CRM PLUSが保存したShopify顧客の `socialplus.line` と現行の `line` タグで本人を照合する。連携済みの会員はShopifyへの再ログインなしで回答できる。署名済みセッションを発行し、回答ページでは現在も同じLINE IDが紐づいていることを確認する。
4. LINE案内用Flowに `https://liff.line.me/<LIFF ID>` を設定する。クーポン用FlowのLINE本文では、Add a variable → customer → metafield → `libase.survey_coupon` の値を選ぶ。既存のShopify経由フォームはマイページでの回答時に使える。
5. テスト顧客限定のまま、実機のLINEトークで起動、本人照合、回答、タグ反映、発行済みクーポンがLINE本文に表示されることを確認する。その後、本番向けに切り替える。

### 別のLINEプロバイダーを使う場合

- 新しい独自LINEログインチャネルでLIFFを登録し、上記の2つのIDと `LIBASE_SURVEY_LINE_MODE=invite` をRenderに設定する。
- Renderの `LIBASE_SURVEY_INVITE_SECRET` に32文字以上のランダムな値を設定し、同じ値をShopify Flowのシークレットに登録する。
- LINE案内用FlowのCRM PLUS送信前に Send HTTP request を入れる。POST先は `https://libase-gacha.onrender.com/survey-line/invite`。ヘッダーに `Content-Type: application/json` と `Authorization: Bearer {{secrets.libase_survey_invite}}` を設定し、本文には `{"customer":{{ customer.id | json }}}` を指定する。
- Run code等でHTTPレスポンスのJSONから `url` を取得する。空の場合は配信せず、値がある場合だけ既存のCRM PLUSアクションでその会員にリンクを送る。招待は48時間有効。LINEのログイントークンは起動の検証に使い、新旧プロバイダーのLINE IDの相互照合には使わない。
- 初回回答を保存するとリンクは無効になる。複数のブラウザで同時に回答しても1件のみ保存される。招待経由の回答では過去の回答を返さない。回答の編集が必要な場合は従来のShopifyマイページを利用する。
- LINE配信テストには、まだ回答していないLINE連携済みのテスト顧客を使う。
