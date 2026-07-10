#!/bin/bash
# Ice RPC Framework 发布脚本
# 用法: ./scripts/publish.sh [dry-run|publish]

set -e

ACTION=${1:-dry-run}
VERSION="0.0.1"

echo "========================================="
echo "Ice RPC Framework 发布脚本"
echo "版本: $VERSION"
echo "操作: $ACTION"
echo "========================================="
echo ""

# 发布
if [ "$ACTION" = "publish" ]; then
    echo "🚀 开始发布..."
    echo ""
    
    # 检查登录状态
    if ! cargo whoami &> /dev/null; then
        echo "❌ 未登录 crates.io，请先运行: cargo login"

    fi
    
    echo "✅ 已登录 crates.io"
    echo ""

    # 发布 ice0-macro
    echo "📦 发布 ice0-macro v$VERSION..."
    cd ice0-macro
    cargo publish --registry crates-io
    cd ..
    echo "✅ ice0-macro 发布成功"
    echo ""

    # 等待 crates.io 索引更新
    echo "⏳ 等待 crates.io 索引更新 (30秒)..."
    sleep 30
    
    # 发布 ice0
    echo "📦 发布 ice0 v$VERSION..."
    cd ice0
    cargo publish --registry crates-io
    cd ..
    echo "✅ ice0 发布成功"
    echo ""
    
    # 可选：发布 icegrid
    read -p "是否发布 icegrid? (y/n): " publish_icegrid
    if [ "$publish_icegrid" = "y" ]; then
        echo "⏳ 等待 crates.io 索引更新 (30秒)..."
        sleep 30
        
        echo "📦 发布 icegrid v$VERSION..."
        cd icegrid
        cargo publish --registry crates-io
        cd ..
        echo "✅ icegrid 发布成功"
        echo ""
    fi
    
    echo "========================================="
    echo "🎉 发布完成！"
    echo "========================================="
    echo ""
    echo "验证发布:"
    echo "  cargo search ice0"
    echo "  cargo search ice0-macro"
    echo ""
    echo "文档将在几分钟后自动生成:"
    echo "  https://docs.rs/ice0"
    echo "  https://docs.rs/ice0-macro"
    echo ""
else
    echo "🧪 Dry-run 模式 - 模拟发布..."
    echo ""
    
    # Dry-run 发布
    echo "📦 测试发布 ice0-macro..."
    cd ice0-macro
    cargo publish --dry-run --registry crates-io
    cd ..
    echo "✅ ice0-macro dry-run 成功"
    echo ""
    
    echo "📦 测试发布 ice0..."
    cd ice0
    cargo publish --dry-run --registry crates-io
    cd ..
    echo "✅ ice0 dry-run 成功"
    echo ""
    
    echo "========================================="
    echo "✅ Dry-run 完成！"
    echo "========================================="
    echo ""
    echo "所有检查通过，可以正式发布:"
    echo "  ./scripts/publish.sh publish"
    echo ""
fi
