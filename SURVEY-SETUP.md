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

   配信文「LIBASEアンケートにご回答いただきありがとうございます。7日間使える15%OFFクーポンをご用意しました。受け取りはこちらから」

   リンクを開くと、ログイン中の回答者に本人の割引コードと期限を表示する。コードをLINE本文に差し込む構成を採る場合、Shopifyの顧客メタフィールド `libase.survey_coupon` と `libase.survey_coupon_expires` を配信アクションの変数選択から確認する。
3. テスト顧客で、回答 → Shopifyタグ → 顧客限定の15%OFF割引 → Flow実行 → LINE受信 → リンクから割引適用を確認する。続けて再回答し、同じ割引が維持され、LINE配信が再度発生しないことを確認する。
4. 現行のLINE連携直後のクーポン配信を、アンケート案内へ切り替える。本番URLは https://libase.shop/apps/libase-survey 。マイページに案内リンクを追加し、LINE連携済みの既存会員も回答できるようにする。本番切替は手順3の確認後に行う。

## 管理画面

回答の件数、タグ別人数、Shopify同期待ち、配信処理への連携件数を確認できる。配信処理への連携はShopifyでのタグ付与を示す。実際の配信結果はFlowおよびCRM PLUSのログで確認する。

管理者は質問文、選択肢、選択肢ごとのタグを編集できる。タグの完全名は `libase-survey:<質問ID>:<タグ末尾>`。過去の回答とタグは回答者が再回答したときに更新される。商品案内はShopify顧客セグメントを作り、CRM PLUSからそのセグメントを選択する。

日付は月日のみ。回答を編集してもクーポンの発行条件や期限は更新されない。他の割引との併用なし。回答・割引の再連携待ちはRender稼働中に再試行する。
