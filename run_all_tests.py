#!/usr/bin/env python3
import unittest
import sys
import os

def run_unit_tests():
    """Запуск unit тестов"""
    print("=" * 60)
    print("ЗАПУСК UNIT ТЕСТОВ")
    print("=" * 60)
    
    loader = unittest.TestLoader()
    start_dir = os.path.join(os.path.dirname(__file__), 'tests/unit')
    suite = loader.discover(start_dir, pattern='test_*.py')
    
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return result

def run_all_tests():
    """Запуск всех тестов"""
    print("Запуск всех тестов...")
    
    # Запускаем только unit тесты
    result = run_unit_tests()
    
    # Выводим итоговую статистику
    print(f"\n{'='*60}")
    print("ИТОГИ ТЕСТИРОВАНИЯ:")
    print(f"Unit тестов: {result.testsRun}")
    print(f"Пройдено: {result.testsRun - len(result.failures) - len(result.errors)}")
    print(f"Провалено: {len(result.failures)}")
    print(f"Ошибок: {len(result.errors)}")
    
    if len(result.failures) == 0 and len(result.errors) == 0:
        print("🎉 ВСЕ UNIT ТЕСТЫ ПРОЙДЕНЫ!")
    else:
        print("⚠️  Есть проблемы с тестами")
    
    print(f"{'='*60}")
    
    print("\nℹ️  Интеграционные тесты требуют отдельного запуска:")
    print("   ./run_integration_docker.sh")
    
    # Возвращаем код выхода
    return 0 if result.wasSuccessful() else 1

if __name__ == '__main__':
    sys.exit(run_all_tests())
